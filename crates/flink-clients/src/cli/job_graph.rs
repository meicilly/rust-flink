//! Preflight the wire document without importing the cluster runtime. Leave
//! partition materialization and operator-specific checks to the JobManager.
use super::deployment::{PARALLELISM, SAVEPOINT};
use crate::deployment::invalid;
use flink_core::{IntermediateDataSetID, JobID, JobVertexID, KeyGroupRangeAssignment, OperatorID};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    fs,
    path::Path,
};

pub(super) const ALLOW: &str = "execution.state-recovery.ignore-unclaimed-state";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Graph {
    #[serde(alias = "version")]
    schema_version: u32,
    #[serde(alias = "name")]
    job_name: String,
    #[serde(alias = "id")]
    job_id: Option<JobID>,
    parallelism: Option<u32>,
    vertices: Vec<Vertex>,
    #[serde(default)]
    edges: Vec<Edge>,
    #[serde(alias = "checkpoint_config")]
    checkpoint: Option<Checkpoint>,
    #[serde(alias = "savepoint_path", alias = "from_savepoint")]
    restore_savepoint_path: Option<String>,
    #[serde(default)]
    allow_non_restored_state: bool,
    target_count: Option<u64>,
    #[serde(rename = "step_delay_ms")]
    _step_delay_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    enabled: Option<bool>,
    #[serde(default)]
    interval_ms: u64,
    timeout_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Vertex {
    id: String,
    name: String,
    parallelism: Option<u32>,
    max_parallelism: Option<u32>,
    slot_sharing_group: Option<String>,
    #[serde(default)]
    operator_ids: Vec<OperatorID>,
    #[serde(default, rename = "metadata")]
    _metadata: BTreeMap<String, String>,
    operator: Option<String>,
    values: Option<Vec<u64>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Edge {
    source: String,
    target: String,
    data_set_id: Option<IntermediateDataSetID>,
    #[serde(alias = "distribution")]
    distribution_pattern: Option<String>,
    #[serde(alias = "partition_type")]
    result_type: Option<String>,
    #[serde(default, rename = "is_forward")]
    _is_forward: bool,
    #[serde(default, rename = "is_broadcast")]
    _is_broadcast: bool,
    #[serde(rename = "output_tag")]
    _output_tag: Option<String>,
    #[serde(default)]
    type_number: u32,
}

fn validate(graph: Graph) -> Result<()> {
    let empty = |s: &str| s.trim().is_empty() || s.contains('\0');
    if graph.schema_version != 1 {
        return Err(invalid("unsupported JobGraph schema_version"));
    }
    if empty(&graph.job_name) || graph.vertices.is_empty() {
        return Err(invalid("JobGraph needs a job_name and at least one vertex"));
    }
    if graph.restore_savepoint_path.as_deref().is_some_and(empty)
        || graph.checkpoint.is_some_and(|c| {
            (c.enabled.unwrap_or(true) && c.interval_ms == 0) || c.timeout_ms == Some(0)
        })
        || graph
            .target_count
            .map(u128::from)
            .is_some_and(|n| n * (n + 1) / 2 > u128::from(u64::MAX))
    {
        return Err(invalid(
            "invalid JobGraph savepoint, checkpoint or target_count",
        ));
    }
    let default = graph.parallelism.unwrap_or(1);
    KeyGroupRangeAssignment::check_parallelism_preconditions(default as i32)?;
    let mut indices = HashMap::new();
    let mut operators = HashSet::new();
    let mut groups = HashMap::new();
    for (index, v) in graph.vertices.iter().enumerate() {
        if empty(&v.id) || empty(&v.name) || v.slot_sharing_group.as_deref().is_some_and(empty) {
            return Err(invalid(
                "invalid JobGraph vertex id, name or slot_sharing_group",
            ));
        }
        if (v.id.len() == 32 && v.id.parse::<JobVertexID>().is_err())
            || !matches!(
                v.operator.as_deref(),
                None | Some("sum" | "min" | "max" | "count")
            )
        {
            return Err(invalid("invalid JobGraph vertex ID or operator"));
        }
        if indices.insert(&v.id, index).is_some()
            || v.operator_ids.iter().any(|id| !operators.insert(id))
        {
            return Err(invalid(format!(
                "duplicate vertex or operator ID at '{}'",
                v.id
            )));
        }
        let p = v.parallelism.unwrap_or(default);
        KeyGroupRangeAssignment::check_parallelism_preconditions(p as i32)?;
        let width = groups
            .entry(v.slot_sharing_group.as_deref().unwrap_or("default"))
            .or_insert(0);
        *width = p.max(*width);
        if let Some(max) = v.max_parallelism {
            KeyGroupRangeAssignment::check_parallelism_preconditions(max as i32)?;
            if max < p {
                return Err(invalid("max_parallelism below vertex parallelism"));
            }
        }
    }
    let slots = groups
        .values()
        .try_fold(0u32, |n, width| n.checked_add(*width))
        .ok_or_else(|| invalid("JobGraph slot count overflow"))?;
    KeyGroupRangeAssignment::check_parallelism_preconditions(slots as i32)?;
    let mut children = vec![Vec::new(); indices.len()];
    let mut incoming = vec![0_usize; indices.len()];
    let mut producers = HashMap::new();
    let mut inputs = HashSet::new();
    for edge in graph.edges {
        let index = |id: &String| {
            indices
                .get(id)
                .copied()
                .ok_or_else(|| invalid(format!("edge refers to unknown vertex '{id}'")))
        };
        let source = index(&edge.source)?;
        let target = index(&edge.target)?;
        if graph.vertices[target].values.is_some()
            || !matches!(
                edge.distribution_pattern.as_deref(),
                None | Some(
                    "ALL_TO_ALL"
                        | "all_to_all"
                        | "AllToAll"
                        | "POINTWISE"
                        | "pointwise"
                        | "Pointwise"
                )
            )
        {
            return Err(invalid(
                "invalid JobGraph edge distribution or non-source values",
            ));
        }
        let kind = match edge.result_type.as_deref() {
            None | Some("PIPELINED" | "pipelined" | "Pipelined") => "pipelined",
            Some("PIPELINED_BOUNDED" | "pipelined_bounded" | "PipelinedBounded") => "bounded",
            Some("BLOCKING" | "blocking" | "Blocking") => "blocking",
            _ => return Err(invalid("invalid JobGraph partition type")),
        };
        if let Some(id) = edge.data_set_id {
            if producers
                .insert(id, (source, kind))
                .is_some_and(|prev| prev != (source, kind))
                || !inputs.insert((id, target, edge.type_number))
            {
                return Err(invalid("conflicting or duplicate JobGraph data set"));
            }
        }
        children[source].push(target);
        incoming[target] += 1;
    }
    let mut ready = VecDeque::new();
    for (i, &count) in incoming.iter().enumerate() {
        if count == 0 {
            if indices.len() > 1 && children[i].is_empty() {
                return Err(invalid("isolated vertex in JobGraph"));
            }
            ready.push_back(i);
        }
    }
    while let Some(i) = ready.pop_front() {
        for &child in &children[i] {
            incoming[child] -= 1;
            if incoming[child] == 0 {
                ready.push_back(child);
            }
        }
    }
    if incoming.iter().any(|n| *n != 0) {
        return Err(invalid("cycle in JobGraph"));
    }
    Ok(())
}

pub(crate) fn load_artifact(
    path: &str,
    from_savepoint: Option<String>,
    parallelism: Option<u32>,
) -> Result<Vec<u8>> {
    let bytes = fs::read(path.strip_prefix("file://").unwrap_or(path))
        .map_err(|e| RhError::new(ErrorCode::Io, format!("read JobGraph '{path}': {e}")))?;
    let parse = |e: serde_json::Error| {
        RhError::new(
            ErrorCode::Serialization,
            format!("invalid JobGraph '{path}': {e}"),
        )
    };
    if !bytes.trim_ascii_start().starts_with(b"{") {
        return Err(invalid("invalid JobGraph JSON: expected an object"));
    }
    let mut graph: Graph = serde_json::from_slice(&bytes).map_err(parse)?;
    let parallelism = parallelism.filter(|_| graph.parallelism.is_none());
    graph.parallelism = graph.parallelism.or(parallelism);
    validate(graph)?;
    if from_savepoint.is_none() && parallelism.is_none() {
        return Ok(bytes);
    }
    let mut json: Value = serde_json::from_slice(&bytes).map_err(parse)?;
    if let Some(parallelism) = parallelism {
        json["parallelism"] = Value::from(parallelism);
    }
    if let Some(path) = from_savepoint {
        let fields = json
            .as_object_mut()
            .ok_or_else(|| invalid("expected a JobGraph object"))?;
        fields.remove("savepoint_path");
        fields.remove("from_savepoint");
        fields.insert("restore_savepoint_path".into(), Value::String(path));
    }
    serde_json::to_vec(&json).map_err(parse)
}

pub(super) fn parallelism(value: &str) -> Result<u32> {
    let p = value
        .parse::<u32>()
        .map_err(|_| invalid("invalid --parallelism"))?;
    KeyGroupRangeAssignment::check_parallelism_preconditions(p as i32)?;
    Ok(p)
}

/// A validated v1 wire document and its separately transported Flink settings.
/// A package file contains `{"job_graph": {...}, "configuration": {...}}`.
/// A directory contains `jobgraph.json` and optionally a flat `config.json`.
#[derive(Debug, Clone)]
pub struct JobGraphPackage {
    pub(crate) graph: Value,
    pub(crate) configuration: BTreeMap<String, String>,
    job_id: Option<JobID>,
}

/// Resolve the local paths and file URLs accepted by the run command.
pub(super) fn local_path(path: &Path) -> &Path {
    path.to_str()
        .and_then(|s| s.strip_prefix("file://"))
        .map_or(path, Path::new)
}

fn read_json(path: &Path) -> Result<Value> {
    let bytes = fs::read(path).map_err(|e| {
        RhError::new(
            ErrorCode::Io,
            format!("read JobGraph '{}': {e}", path.display()),
        )
    })?;
    serde_json::from_slice(&bytes).map_err(|e| {
        RhError::new(
            ErrorCode::Serialization,
            format!("invalid JobGraph '{}': {e}", path.display()),
        )
    })
}

fn settings(value: Value) -> Result<BTreeMap<String, String>> {
    let Value::Object(fields) = value else {
        return Err(invalid("JobGraph configuration must be an object"));
    };
    fields
        .into_iter()
        .map(|(key, value)| {
            let value = match value {
                Value::String(s) => s,
                Value::Number(_) | Value::Bool(_) => value.to_string(),
                _ => {
                    return Err(invalid(format!(
                        "expected a scalar configuration value for '{key}'"
                    )))
                }
            };
            Ok((key, value))
        })
        .collect()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bundle {
    #[serde(alias = "jobGraph")]
    job_graph: Value,
    #[serde(default, alias = "config")]
    configuration: Option<Value>,
}

impl JobGraphPackage {
    /// Load a plain graph, bundle or directory. Explicit overrides win over
    /// packaged settings. The source files are never rewritten. To execute
    /// a JAR's entry point, use [`Self::from_jar`] instead.
    pub fn load(path: impl AsRef<Path>, overrides: BTreeMap<String, String>) -> Result<Self> {
        let path = local_path(path.as_ref());
        let mut configuration = BTreeMap::new();
        let mut graph = if path.is_dir() {
            let config = path.join("config.json");
            if config.try_exists()? {
                configuration = settings(read_json(&config)?)?;
            }
            read_json(&path.join("jobgraph.json"))?
        } else {
            read_json(path)?
        };
        if graph.get("job_graph").is_some() || graph.get("jobGraph").is_some() {
            let bundle: Bundle = serde_json::from_value(graph)
                .map_err(|e| invalid(format!("invalid JobGraph bundle: {e}")))?;
            graph = bundle.job_graph;
            if let Some(config) = bundle.configuration {
                configuration.extend(settings(config)?);
            }
        }
        configuration.extend(overrides);
        Self::from_graph(graph, configuration)
    }

    /// Apply run settings and preflight a v1 graph before deployment or submission.
    pub(super) fn from_graph(
        mut graph: Value,
        mut configuration: BTreeMap<String, String>,
    ) -> Result<Self> {
        for (k, v) in &configuration {
            if k.is_empty()
                || k.contains(['=', '\0'])
                || k.contains(char::is_whitespace)
                || k.contains(char::is_control)
                || v.trim().is_empty()
                || v.contains(char::is_control)
            {
                return Err(invalid("invalid JobGraph configuration key or value"));
            }
        }
        let fields = graph
            .as_object_mut()
            .ok_or_else(|| invalid("invalid JobGraph: expected an object"))?;
        if let Some(value) = configuration.get(PARALLELISM) {
            let p = parallelism(value)?;
            fields.insert("parallelism".into(), p.into());
            // Keep explicit per-operator widths. Missing/null widths inherit
            // the new graph default, including during max_parallelism checks.
            if let Some(vertices) = fields.get_mut("vertices").and_then(Value::as_array_mut) {
                for vertex in vertices
                    .iter_mut()
                    .filter(|v| v.is_object() && v["parallelism"].is_null())
                {
                    vertex["parallelism"] = p.into();
                }
            }
        }
        if let Some(path) = configuration.get(SAVEPOINT) {
            fields.remove("savepoint_path");
            fields.remove("from_savepoint");
            fields.insert("restore_savepoint_path".into(), path.clone().into());
        }
        if let Some(allow) = configuration.get(ALLOW) {
            let allow = allow
                .parse::<bool>()
                .map_err(|_| invalid(format!("{ALLOW} must be true or false")))?;
            fields.insert("allow_non_restored_state".into(), allow.into());
        }
        if let Some(name) = configuration
            .get("job.name")
            .or_else(|| configuration.get("pipeline.name"))
        {
            fields.remove("name");
            fields.insert("job_name".into(), name.clone().into());
        }
        if let Some(id) = configuration
            .get("job.id")
            .or_else(|| configuration.get("$internal.pipeline.job-id"))
        {
            fields.remove("id");
            fields.insert("job_id".into(), id.clone().into());
        }
        for (key, field) in [
            ("job.target-count", "target_count"),
            ("job.step-delay-ms", "step_delay_ms"),
        ] {
            if let Some(raw) = configuration.get(key) {
                let value = raw
                    .parse::<u64>()
                    .map_err(|_| invalid(format!("invalid {key}")))?;
                fields.insert(field.into(), value.into());
            }
        }
        let parsed: Graph =
            Graph::deserialize(&graph).map_err(|e| invalid(format!("invalid JobGraph: {e}")))?;
        let job_id = parsed.job_id;
        if let Some(path) = &parsed.restore_savepoint_path {
            configuration.insert(SAVEPOINT.into(), path.clone());
        } else if parsed.allow_non_restored_state {
            return Err(invalid(
                "--allowNonRestoredState requires a savepoint restore path (-s)",
            ));
        }
        if parsed.allow_non_restored_state {
            configuration.insert(ALLOW.into(), "true".into());
        }
        if let Some(p) = parsed.parallelism {
            configuration.insert(PARALLELISM.into(), p.to_string());
        }
        validate(parsed)?;
        Ok(Self {
            graph,
            configuration,
            job_id,
        })
    }

    /// The validated v1 document, including any per-vertex operator metadata.
    pub fn job_graph(&self) -> &Value {
        &self.graph
    }

    /// Effective client and Flink settings, separate from the submitted graph.
    pub fn configuration(&self) -> &BTreeMap<String, String> {
        &self.configuration
    }

    /// Application entrypoints start the graph themselves. Pin its identity
    /// before staging so the client can follow it without a second submission.
    pub(super) fn bind_job_id(&mut self) -> JobID {
        let id = *self.job_id.get_or_insert_with(JobID::new);
        self.graph.as_object_mut().unwrap().remove("id");
        self.graph["job_id"] = id.to_string().into();
        self.configuration.insert("job.id".into(), id.to_string());
        id
    }
}
