//! Manager REST views backed by resource registrations and slot reservations.
use super::{metrics, query, Monitor, Response, BAD_REQUEST, NOT_FOUND, OK};
use crate::{dto::now_ms, WebMonitorBackend};
use flink_runtime_control::RegisteredTaskExecutor;
use rh_common_error::Result;
use serde_json::{json, Value};
use std::fmt::Write;

fn taskmanager(tm: &RegisteredTaskExecutor, observed: i64) -> Value {
    let hw = &tm.hardware;
    let memory = &tm.memory_configuration;
    // Resource profiles use MiB per Flink's REST contract. The registration
    // itself uses bytes. Native slots split the process resources equally.
    let resource = |slots: u32| {
        let total = tm.num_slots.max(1);
        let mib = |bytes: u64| {
            (u128::from(bytes) * u128::from(slots) / u128::from(total) / (1024 * 1024)) as u64
        };
        json!({
            "cpuCores": f64::from(hw.cpu_cores) * f64::from(slots) / f64::from(total),
            "taskHeapMemory": mib(memory.task_heap), "taskOffHeapMemory": mib(memory.task_off_heap),
            "managedMemory": mib(memory.managed_memory), "networkMemory": mib(memory.network_memory)
        })
    };
    json!({
        "id": tm.resource_id.resource_id, "path": tm.rpc_address,
        "dataPort": -1, "jmxPort": -1, "blocked": false,
        // The last observation of a live registration is our heartbeat proxy.
        "timeSinceLastHeartbeat": observed,
        "slotsNumber": tm.num_slots, "freeSlots": tm.free_slots,
        "totalResource": resource(tm.num_slots), "freeResource": resource(tm.free_slots),
        "hardware": {
            "cpuCores": hw.cpu_cores, "physicalMemory": hw.physical_memory,
            "freeMemory": hw.free_memory, "managedMemory": hw.managed_memory
        },
        "memoryConfiguration": {
            "frameworkHeap": memory.framework_heap, "frameworkOffHeap": memory.framework_off_heap,
            "jvmMetaspace": memory.jvm_metaspace, "jvmOverhead": memory.jvm_overhead,
            "managedMemory": memory.managed_memory, "networkMemory": memory.network_memory,
            "taskHeap": memory.task_heap, "taskOffHeap": memory.task_off_heap,
            "totalFlinkMemory": memory.total_flink_memory, "totalProcessMemory": memory.total_process_memory
        }
    })
}

pub(super) async fn list(backend: &impl WebMonitorBackend, legacy: bool) -> Result<Response> {
    let workers = backend.taskmanagers().await?;
    let observed = now_ms();
    let list: Vec<_> = workers
        .iter()
        .map(|tm| {
            if legacy {
                json!({"id": tm.resource_id.resource_id})
            } else {
                taskmanager(tm, observed)
            }
        })
        .collect();
    Ok(Response::json(OK, json!({"taskmanagers": list})))
}

pub(super) fn config(monitor: &Monitor<impl WebMonitorBackend>) -> Response {
    // Only expose known monitor settings. Job properties can contain secrets.
    let mut settings = vec![
        json!({"key": "rest.address", "value": monitor.address.ip().to_string()}),
        json!({"key": "rest.port", "value": monitor.address.port().to_string()}),
        json!({"key": "rest.profiling.enabled", "value": "false"}),
    ];
    if let Some(limit) = monitor.backend.jobmanager_memory_limit_bytes() {
        settings.push(json!({"key": "jobmanager.memory.process.size", "value": limit.to_string()}));
    }
    Response::json(OK, settings)
}

pub(super) fn environment() -> Response {
    Response::json(
        OK,
        json!({
            "jvm": {"version": "Rust-Flink 2.0.0", "arch": std::env::consts::ARCH, "options": []},
            "classpath": []
        }),
    )
}

fn unknown() -> Response {
    Response::error(NOT_FOUND, "Unknown TaskManager")
}

pub(super) async fn log_url(backend: &impl WebMonitorBackend, id: &str) -> Result<Response> {
    let id = query::taskmanager_id(id)?;
    if !backend
        .taskmanager_locations()
        .await?
        .iter()
        .any(|(tm, _)| *tm == id)
    {
        return Ok(unknown());
    }
    // A resource ID may itself contain reserved URL characters.
    let mut url = String::from("/taskmanagers/");
    for byte in id.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            url.push(char::from(byte));
        } else {
            write!(url, "%{byte:02X}").unwrap();
        }
    }
    url.push_str("/log");
    Ok(Response::json(OK, json!({"url": url})))
}

async fn logs(
    backend: &impl WebMonitorBackend,
    id: Option<&str>,
    resource: &[&str],
    query: &str,
) -> Result<Response> {
    let name = if id.is_some() {
        "taskmanager.log"
    } else {
        "jobmanager.log"
    };
    // Only virtual log names are served. Never resolve a client path on disk.
    if let ["logs", file] = resource {
        let file = query::decode(file)?;
        if file == name.replace(".log", ".out").as_bytes() {
            if let Some(id) = id {
                if backend.taskmanager_log(id).await?.is_none() {
                    return Ok(unknown());
                }
            }
            return Response::log(String::new(), query);
        }
        if file != name.as_bytes() {
            return Ok(Response::error(NOT_FOUND, "Unknown log file"));
        }
    }
    let log = match id {
        None => backend.jobmanager_log().await?,
        Some(id) => match backend.taskmanager_log(id).await? {
            Some(log) => log,
            None => return Ok(unknown()),
        },
    };
    if resource == ["logs"] {
        return Ok(Response::json(
            OK,
            json!({
                "logs": [{"name": name, "size": log.len(), "mtime": now_ms()}]
            }),
        ));
    }
    Response::log(log, query)
}

async fn thread_dump(
    backend: &impl WebMonitorBackend,
    tm: Option<&RegisteredTaskExecutor>,
) -> Result<Response> {
    // Native workers expose activity summaries, not JVM stack frames.
    let (name, summary) = if let Some(tm) = tm {
        (
            format!("TaskManager {}", tm.resource_id.resource_id),
            format!("{} of {} slots free", tm.free_slots, tm.num_slots),
        )
    } else {
        let overview = backend.overview().await?;
        (
            "JobManager".to_owned(),
            format!(
                "{} running jobs, {} registered TaskManagers",
                overview.jobs_running, overview.taskmanagers
            ),
        )
    };
    Ok(Response::json(
        OK,
        json!({"threadInfos": [{
            "threadName": name, "stringifiedThreadInfo": format!("{name}: {summary}\n")
        }]}),
    ))
}

pub(super) async fn route(
    monitor: &Monitor<impl WebMonitorBackend>,
    method: &str,
    id: Option<&str>,
    resource: &[&str],
    query: &str,
) -> Result<Response> {
    match (method, resource) {
        ("GET", _) | ("POST", ["profiler"]) => {}
        (_, ["profiler"]) => return Ok(Response::method_not_allowed("GET, POST")),
        _ => return Ok(Response::method_not_allowed("GET")),
    }
    let backend = &monitor.backend;
    let id = id.map(query::taskmanager_id).transpose()?;
    if matches!(resource, ["log" | "logs"] | ["logs", _]) {
        return logs(backend, id.as_deref(), resource, query).await;
    }
    let worker = if let Some(id) = id {
        let Some(tm) = backend
            .taskmanagers()
            .await?
            .into_iter()
            .find(|tm| tm.resource_id.resource_id == id)
        else {
            return Ok(unknown());
        };
        Some(tm)
    } else {
        None
    };
    Ok(match (worker.as_ref(), resource) {
        (Some(tm), []) => {
            let mut detail = taskmanager(tm, now_ms());
            detail["metrics"] = metrics::taskmanager_memory();
            detail["allocatedSlots"] = json!([]);
            Response::json(OK, detail)
        }
        (None, ["config"]) => config(monitor),
        (None, ["environment"]) => environment(),
        (tm, ["metrics"]) => metrics::manager(backend, tm, query).await?,
        (_, ["stdout"]) => Response::log(String::new(), query)?,
        (tm, ["thread-dump"]) => thread_dump(backend, tm).await?,
        (_, ["profiler"]) if method == "GET" => Response::json(OK, json!({"profilingList": []})),
        (_, ["profiler"] | ["profiler", _]) => Response::error(
            BAD_REQUEST,
            "Profiling is disabled (rest.profiling.enabled=false) on this Rust-Flink monitor",
        ),
        _ => Response::error(NOT_FOUND, "Unknown endpoint"),
    })
}
