//! The dashboard reads individual metrics as strings and aggregates as numbers.
use super::{query, Response, OK};
use crate::{BackPressureSample, JobDetailsInfo, JobVertexInfo, SubtaskSample, WebMonitorBackend};
use flink_runtime_control::RegisteredTaskExecutor;
use rh_common_error::Result;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeSet;

pub(super) fn io_metrics() -> Value {
    // No I/O counters are reported by the counter RPC. Keep the incomplete
    // flags so the dashboard can distinguish this from a measured zero.
    json!({
        "read-bytes": 0, "read-bytes-complete": false,
        "write-bytes": 0, "write-bytes-complete": false,
        "read-records": 0, "read-records-complete": false,
        "write-records": 0, "write-records-complete": false
    })
}

#[derive(Serialize)]
struct Metric<T> {
    id: T,
    #[serde(skip_serializing_if = "Option::is_none")]
    value: Option<String>,
}

// The native runtime has no JVM pools or collectors. Keep both dashboard
// representations of these counters in sync, including the buffer pools.
const JVM_MEMORY: &[(&str, &str)] = &[
    ("Status.JVM.Memory.Heap.Used", "heapUsed"),
    ("Status.JVM.Memory.Heap.Committed", "heapCommitted"),
    ("Status.JVM.Memory.Heap.Max", "heapMax"),
    ("Status.JVM.Memory.NonHeap.Used", "nonHeapUsed"),
    ("Status.JVM.Memory.NonHeap.Committed", "nonHeapCommitted"),
    ("Status.JVM.Memory.NonHeap.Max", "nonHeapMax"),
    ("Status.JVM.Memory.Direct.Count", "directCount"),
    ("Status.JVM.Memory.Direct.MemoryUsed", "directUsed"),
    ("Status.JVM.Memory.Direct.TotalCapacity", "directMax"),
    ("Status.JVM.Memory.Mapped.Count", "mappedCount"),
    ("Status.JVM.Memory.Mapped.MemoryUsed", "mappedUsed"),
    ("Status.JVM.Memory.Mapped.TotalCapacity", "mappedMax"),
];

pub(super) fn taskmanager_memory() -> Value {
    let mut values = json!({"garbageCollectors": []});
    for &(_, key) in JVM_MEMORY {
        values[key] = json!(0);
    }
    values
}

pub(super) async fn manager(
    backend: &impl WebMonitorBackend,
    tm: Option<&RegisteredTaskExecutor>,
    query: &str,
) -> Result<Response> {
    let get = query::parameter(query, "get")?;
    let mut counters = vec![
        ("Status.JVM.Memory.Metaspace.Used", 0),
        ("Status.JVM.Memory.Metaspace.Max", 0),
        ("Status.JVM.CPU.Load", 0),
    ];
    counters.extend(JVM_MEMORY.iter().map(|&(id, _)| (id, 0)));
    if let Some(tm) = tm {
        counters.extend([
            ("taskSlotsAvailable", u64::from(tm.free_slots)),
            ("taskSlotsTotal", u64::from(tm.num_slots)),
            ("Status.Flink.Memory.Managed.Used", 0),
            ("Status.Flink.Memory.Managed.Total", 0),
            ("Status.Shuffle.Netty.UsedMemory", 0),
            ("Status.Shuffle.Netty.TotalMemory", 0),
        ]);
    } else {
        let overview = backend.overview().await?;
        counters.extend([
            ("taskSlotsAvailable", overview.slots_available),
            ("taskSlotsTotal", overview.slots_total),
            ("numRegisteredTaskManagers", overview.taskmanagers as u64),
            ("numRunningJobs", overview.jobs_running as u64),
        ]);
    }
    let result: Vec<_> = match get.as_deref() {
        None => counters
            .iter()
            .map(|&(id, _)| Metric { id, value: None })
            .collect(),
        Some(get) => get
            .split(',')
            .filter_map(|id| {
                let (_, value) = counters.iter().find(|(key, _)| *key == id)?;
                Some(Metric {
                    id,
                    value: Some(value.to_string()),
                })
            })
            .collect(),
    };
    Ok(Response::json(OK, result))
}

pub(super) async fn job(
    backend: &impl WebMonitorBackend,
    job: &JobDetailsInfo,
    query: &str,
) -> Result<Response> {
    const NAMES: [&str; 3] = ["uptime", "fullRestarts", "numRestarts"];
    let Some(get) = query::parameter(query, "get")? else {
        return Ok(Response::json(
            OK,
            NAMES.map(|id| Metric { id, value: None }),
        ));
    };
    let mut restarts = None;
    let mut result = Vec::new();
    for id in get.split(',') {
        let value = match id {
            "uptime" => job.duration.max(0).to_string(),
            "fullRestarts" | "numRestarts" => {
                if restarts.is_none() {
                    restarts = Some(backend.job_restarts(job.jid).await?);
                }
                restarts.unwrap().to_string()
            }
            _ => continue,
        };
        result.push(Metric {
            id,
            value: Some(value),
        });
    }
    Ok(Response::json(OK, result))
}

const WATERMARK: &str = "currentInputWatermark";
const METRICS: [&str; 12] = [
    "numRecordsIn",
    "numRecordsOut",
    "numBytesIn",
    "numBytesOut",
    "numRecordsInPerSecond",
    "numRecordsOutPerSecond",
    "numBytesInPerSecond",
    "numBytesOutPerSecond",
    "busyTimeMsPerSecond",
    "idleTimeMsPerSecond",
    "backPressuredTimeMsPerSecond",
    WATERMARK,
];
const AGGREGATES: [&str; 5] = ["min", "max", "avg", "sum", "skew"];

pub(super) fn watermarks(count: usize) -> Response {
    let entries: Vec<_> = (0..count)
        .map(|i| Metric {
            id: format!("{i}.{WATERMARK}"),
            value: Some(i64::MIN.to_string()),
        })
        .collect();
    Response::json(OK, entries)
}

fn value(name: &str, sample: SubtaskSample) -> i64 {
    let ratio = match name {
        "busyTimeMsPerSecond" => sample.busy_ratio,
        "idleTimeMsPerSecond" => sample.idle_ratio,
        "backPressuredTimeMsPerSecond" => sample.ratio,
        WATERMARK => return i64::MIN,
        _ => return 0,
    };
    (ratio * 1000.0).round() as i64
}

fn aggregate(id: &str, values: &[i64], keys: &[&str]) -> Value {
    let sum = values.iter().map(|v| *v as f64).sum::<f64>();
    let avg = sum / values.len() as f64;
    let mut entry = json!({ "id": id });
    for &key in keys {
        entry[key] = match key {
            "min" => json!(values.iter().min()),
            "max" => json!(values.iter().max()),
            "avg" => json!(avg),
            "sum" => json!(sum),
            // Flink's DoubleDataSkew uses mean absolute deviation as a percentage of the mean.
            "skew" if avg > 0.0 => {
                let deviation: f64 = values.iter().map(|&v| (v as f64 - avg).abs()).sum();
                json!((deviation / sum * 100.0).min(100.0))
            }
            _ => json!(0),
        };
    }
    entry
}

fn indices(query: &str, count: usize) -> Result<Vec<usize>> {
    let Some(filter) = query::parameter(query, "subtasks")? else {
        return Ok((0..count).collect());
    };
    let mut selected = BTreeSet::new();
    for token in filter.split(',') {
        let index = token
            .parse::<usize>()
            .ok()
            .filter(|i| *i < count)
            .ok_or_else(|| query::invalid("Invalid subtask index"))?;
        selected.insert(index);
    }
    Ok(selected.into_iter().collect())
}

pub(super) async fn vertex(
    backend: &impl WebMonitorBackend,
    job: &JobDetailsInfo,
    vertex: &JobVertexInfo,
    query: &str,
    subtasks: bool,
) -> Result<Response> {
    let get = query::parameter(query, "get")?;
    let agg = query::parameter(query, "agg")?;
    let keys: Vec<_> = agg
        .as_deref()
        .map_or_else(|| AGGREGATES.to_vec(), |s| s.split(',').collect());
    if keys.iter().any(|key| !AGGREGATES.contains(key)) {
        return Err(query::invalid("Unknown aggregation"));
    }
    let selected = indices(query, vertex.subtask_count()?)?;
    let Some(get) = get else {
        if subtasks {
            return Ok(Response::json(
                OK,
                METRICS.map(|id| Metric { id, value: None }),
            ));
        }
        let list: Vec<_> = selected
            .iter()
            .flat_map(|i| {
                METRICS.map(|name| Metric {
                    id: format!("{i}.{name}"),
                    value: None,
                })
            })
            .collect();
        return Ok(Response::json(OK, list));
    };
    let sample = BackPressureSample::resolve(
        vertex,
        backend.backpressure_sample(job.jid, vertex.id).await?,
    )?;
    let mut result = Vec::new();
    for id in get.split(',') {
        let (name, indices) = match id.split_once('.') {
            Some((index, name)) if !subtasks => {
                let Some(index) = index
                    .parse::<usize>()
                    .ok()
                    .and_then(|i| selected.binary_search(&i).ok())
                else {
                    continue;
                };
                (name, &selected[index..=index])
            }
            _ => (id, selected.as_slice()),
        };
        if !METRICS.contains(&name) {
            continue;
        }
        let values: Vec<_> = indices
            .iter()
            .map(|&i| value(name, sample.subtasks[i]))
            .collect();
        if subtasks || agg.is_some() {
            result.push(aggregate(id, &values, &keys));
        } else {
            let value = if name == WATERMARK {
                i64::MIN
            } else {
                values.iter().sum()
            };
            result.push(json!({ "id": id, "value": value.to_string() }));
        }
    }
    Ok(Response::json(OK, result))
}
