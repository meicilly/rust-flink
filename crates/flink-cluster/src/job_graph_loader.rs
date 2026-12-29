//! Version 1 job files use vertex IDs as edge endpoints. For example:
//! ```json
//! {"schema_version":1,"job_name":"totals","parallelism":2,
//!  "vertices":[{"id":"in","name":"input"},{"id":"out","name":"total","parallelism":1}],
//!  "edges":[{"source":"in","target":"out","distribution_pattern":"ALL_TO_ALL"}],
//!  "checkpoint":{"interval_ms":10000},"target_count":100}
//! ```
//! Flink IDs use 32 hexadecimal digits. Symbolic vertex IDs are file-local
//! references. Specify operator_ids to keep state identity across submissions.
//!
//! For a distributed stream, replace `target_count` with a top-level block
//! such as `"streaming_pipeline": {"workload":"keyed_state","record_count":20000,
//! "num_keys":2048,"value_size_bytes":1024,"checkpoint_interval_records":5000}`.
//! Each slot hosts a source and a keyed consumer. They may be described by
//! one logical vertex or two vertices joined by a pipelined ALL_TO_ALL edge.
use flink_core::{IntermediateDataSetID, JobID, JobVertexID, KeyGroupRangeAssignment, OperatorID};
use flink_runtime_control::{
    jvm_worker::{JvmOperatorMetadata, EXECUTION_MODE_RUST_NATIVE, META_EXECUTION_MODE},
    DistributionPattern, IntermediateDataSet, JobEdge, JobGraph, JobVertex, ResultPartitionType,
    StreamingPipeline,
};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
};

pub const JOB_GRAPH_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerializedJobGraph {
    #[serde(alias = "version")]
    pub schema_version: u32,
    #[serde(default, alias = "id")]
    pub job_id: Option<JobID>,
    #[serde(alias = "name")]
    pub job_name: String,
    #[serde(default)]
    pub parallelism: Option<u32>,
    pub vertices: Vec<SerializedJobVertex>,
    #[serde(default)]
    pub edges: Vec<SerializedJobEdge>,
    #[serde(default, alias = "checkpoint_config")]
    pub checkpoint: Option<JobCheckpointConfig>,
    #[serde(default, alias = "savepoint_path", alias = "from_savepoint")]
    pub restore_savepoint_path: Option<PathBuf>,
    #[serde(default)]
    pub allow_non_restored_state: bool,
    /// Parameters of the distributed numeric source. Omitted values come from
    /// the entry point, or from the standalone defaults for REST submissions.
    #[serde(default)]
    pub target_count: Option<u64>,
    #[serde(default)]
    pub step_delay_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streaming_pipeline: Option<StreamingPipeline>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerializedJobVertex {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub operator_ids: Vec<OperatorID>,
    /// Opaque operator settings carried unchanged into the runtime vertex.
    #[serde(
        default,
        alias = "operator_config",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub metadata: BTreeMap<String, String>,
    #[serde(default)]
    pub parallelism: Option<u32>,
    #[serde(default)]
    pub max_parallelism: Option<u32>,
    #[serde(default)]
    pub slot_sharing_group: Option<String>,
    #[serde(default)]
    pub operator: VertexOperator,
    /// A bounded numeric source. Record i belongs to subtask i % parallelism.
    /// Without values, source subtasks emit their counter partials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub values: Option<Vec<u64>>,
}

/// A subtask reduces the numeric partials delivered by its input partitions.
/// Sources receive the distributed worker's partial. Arithmetic follows Java
/// long's wrapping semantics. Multiple sinks are reported in topological order.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VertexOperator {
    #[default]
    Sum,
    Min,
    Max,
    Count,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SerializedJobEdge {
    pub source: String,
    pub target: String,
    #[serde(default)]
    pub data_set_id: Option<IntermediateDataSetID>,
    #[serde(default, alias = "distribution")]
    pub distribution_pattern: EdgeDistribution,
    #[serde(default, alias = "partition_type")]
    pub result_type: PartitionType,
    #[serde(default)]
    pub is_broadcast: bool,
    #[serde(default)]
    pub is_forward: bool,
    #[serde(default)]
    pub type_number: u32,
    /// Select this side output of the producer, or its main output if absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tag: Option<String>,
}

#[derive(Debug, Default, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum EdgeDistribution {
    #[default]
    #[serde(alias = "all_to_all", alias = "AllToAll")]
    AllToAll,
    #[serde(alias = "pointwise", alias = "Pointwise")]
    Pointwise,
}

#[derive(Debug, Default, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PartitionType {
    #[default]
    #[serde(alias = "pipelined", alias = "Pipelined")]
    Pipelined,
    #[serde(alias = "pipelined_bounded", alias = "PipelinedBounded")]
    PipelinedBounded,
    #[serde(alias = "blocking", alias = "Blocking")]
    Blocking,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobCheckpointConfig {
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub interval_ms: u64,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
}

fn enabled() -> bool {
    true
}

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

fn check_text(value: &str, name: &str) -> Result<()> {
    if value.trim().is_empty() || value.contains('\0') {
        return Err(invalid(format!(
            "{name} must be nonempty and contain no NUL"
        )));
    }
    Ok(())
}

fn parallelism(value: u32) -> Result<()> {
    KeyGroupRangeAssignment::check_parallelism_preconditions(value as i32)
}

pub(crate) fn worker_metadata(
    metadata: &BTreeMap<String, String>,
) -> Result<Option<JvmOperatorMetadata>> {
    match metadata.get(META_EXECUTION_MODE).map(String::as_str) {
        None | Some(EXECUTION_MODE_RUST_NATIVE) => Ok(None),
        _ => JvmOperatorMetadata::from_metadata(metadata),
    }
}

impl SerializedJobGraph {
    pub fn validate(&self) -> Result<()> {
        self.to_job_graph().map(drop)
    }

    fn validate_pipeline(&self, pipeline: &StreamingPipeline) -> Result<()> {
        pipeline.validate()?;
        if self.target_count.is_some() || self.checkpoint.as_ref().is_some_and(|c| !c.enabled) {
            return Err(invalid(
                "streaming_pipeline cannot use target_count or disable checkpointing",
            ));
        }
        match (self.vertices.as_slice(), self.edges.as_slice()) {
            ([_], []) => {}
            ([a, b], [edge])
                if a.parallelism.or(self.parallelism).unwrap_or(1)
                    == b.parallelism.or(self.parallelism).unwrap_or(1)
                    && a.slot_sharing_group.as_deref().unwrap_or("default")
                        == b.slot_sharing_group.as_deref().unwrap_or("default")
                    && edge.distribution_pattern == EdgeDistribution::AllToAll
                    && edge.result_type != PartitionType::Blocking
                    && !edge.is_broadcast
                    && !edge.is_forward
                    && edge.output_tag.is_none() => {}
            _ => {
                return Err(invalid(
                    "streaming_pipeline requires one vertex or two equal-width vertices sharing slots with a pipelined ALL_TO_ALL edge",
                ))
            }
        }
        Ok(())
    }

    pub fn to_job_graph(&self) -> Result<JobGraph> {
        if self.schema_version != JOB_GRAPH_SCHEMA_VERSION {
            return Err(invalid(format!(
                "unsupported JobGraph schema_version {}",
                self.schema_version
            )));
        }
        check_text(&self.job_name, "job_name")?;
        if self.vertices.is_empty() {
            return Err(invalid("empty JobGraph: vertices are required"));
        }
        if let Some(pipeline) = &self.streaming_pipeline {
            self.validate_pipeline(pipeline)?;
        }
        if let Some(path) = &self.restore_savepoint_path {
            check_text(&path.to_string_lossy(), "restore_savepoint_path")?;
        }
        if let Some(checkpoint) = &self.checkpoint {
            if (checkpoint.enabled && checkpoint.interval_ms == 0)
                || checkpoint.timeout_ms == Some(0)
            {
                return Err(invalid(
                    "checkpoint interval_ms and timeout_ms must be positive",
                ));
            }
        }
        if let Some(target) = self.target_count.map(u128::from) {
            if target * (target + 1) / 2 > u128::from(u64::MAX) {
                return Err(invalid("target_count exceeds the distributed source range"));
            }
        }
        let default = self.parallelism.unwrap_or(1);
        parallelism(default)?;
        let mut indices = HashMap::new();
        let mut operators = HashSet::new();
        let mut vertices = Vec::with_capacity(self.vertices.len());
        for v in &self.vertices {
            check_text(&v.id, "vertex id")?;
            check_text(&v.name, "vertex name")?;
            let worker = worker_metadata(&v.metadata)
                .map_err(|error| invalid(format!("vertex '{}': {}", v.id, error.message)))?;
            if self.streaming_pipeline.is_some()
                && (worker.is_some()
                    || v.values.is_some()
                    || v.operator != VertexOperator::default()
                    || v.metadata.contains_key("m16.elements")
                    || v.metadata.contains_key("m16.description"))
            {
                return Err(invalid(
                    "streaming_pipeline cannot mix numeric, JVM or SQL operators",
                ));
            }
            if let Some(group) = &v.slot_sharing_group {
                check_text(group, "slot_sharing_group")?;
            }
            if indices.insert(v.id.as_str(), vertices.len()).is_some() {
                return Err(invalid(format!("duplicate vertex id '{}'", v.id)));
            }
            let p = v.parallelism.unwrap_or(default);
            parallelism(p)?;
            if let Some(max) = v.max_parallelism {
                parallelism(max)?;
                if max < p {
                    return Err(invalid(format!(
                        "max_parallelism below parallelism for '{}'",
                        v.id
                    )));
                }
            }
            for operator in &v.operator_ids {
                if !operators.insert(*operator) {
                    return Err(invalid(format!("duplicate operator id {operator}")));
                }
            }
            let id = if v.id.len() == 32 {
                v.id.parse()
                    .map_err(|_| invalid(format!("invalid vertex id '{}'", v.id)))?
            } else {
                JobVertexID::new()
            };
            vertices.push(JobVertex {
                id,
                name: v.name.clone(),
                operator_ids: v.operator_ids.clone(),
                metadata: v.metadata.clone(),
                parallelism: p,
                max_parallelism: v.max_parallelism,
                inputs: Vec::new(),
                results: Vec::new(),
            });
        }
        let index = |id: &str| {
            indices
                .get(id)
                .copied()
                .ok_or_else(|| invalid(format!("edge refers to unknown vertex '{id}'")))
        };
        let mut results = HashMap::new();
        let mut inputs = HashSet::new();
        for edge in &self.edges {
            let source = index(&edge.source)?;
            let target = index(&edge.target)?;
            let id = edge.data_set_id.unwrap_or_default();
            let result_type = match edge.result_type {
                PartitionType::Pipelined => ResultPartitionType::Pipelined,
                PartitionType::PipelinedBounded => ResultPartitionType::PipelinedBounded,
                PartitionType::Blocking => ResultPartitionType::Blocking,
            };
            match results.insert(id, (source, result_type)) {
                None => {
                    let producer = vertices[source].id;
                    vertices[source].results.push(IntermediateDataSet {
                        id,
                        producer,
                        result_type,
                    });
                }
                Some(previous) if previous != (source, result_type) => {
                    return Err(invalid(format!(
                        "conflicting producers or types for data set {id}"
                    )));
                }
                _ => {}
            }
            if !inputs.insert((id, target, edge.type_number)) {
                return Err(invalid(format!("duplicate input for data set {id}")));
            }
            let vertex = &mut vertices[target];
            vertex.inputs.push(JobEdge {
                source: id,
                target: vertex.id,
                distribution_pattern: match edge.distribution_pattern {
                    EdgeDistribution::AllToAll => DistributionPattern::AllToAll,
                    EdgeDistribution::Pointwise => DistributionPattern::Pointwise,
                },
                is_broadcast: edge.is_broadcast,
                is_forward: edge.is_forward,
                type_number: edge.type_number,
                output_tag: edge.output_tag.clone(),
            });
        }
        for (vertex, config) in vertices.iter().zip(&self.vertices) {
            if config.values.is_some() && !vertex.inputs.is_empty() {
                return Err(invalid(format!(
                    "only source vertices can define values: '{}'",
                    config.id
                )));
            }
        }
        let graph = JobGraph {
            job_id: self.job_id.unwrap_or_default(),
            job_name: self.job_name.clone(),
            vertices,
        };
        validate_topology(&graph)?;
        Ok(graph)
    }

    /// Preserve runtime IDs, including shared intermediate data sets.
    pub fn from_job_graph(graph: &JobGraph) -> Result<Self> {
        validate_topology(graph)?;
        let mut vertices = Vec::new();
        let mut edges = Vec::new();
        let mut results = HashMap::new();
        for vertex in &graph.vertices {
            vertices.push(SerializedJobVertex {
                id: vertex.id.to_string(),
                name: vertex.name.clone(),
                operator_ids: vertex.operator_ids.clone(),
                metadata: vertex.metadata.clone(),
                parallelism: Some(vertex.parallelism),
                max_parallelism: vertex.max_parallelism,
                slot_sharing_group: None,
                operator: VertexOperator::default(),
                values: None,
            });
            for result in &vertex.results {
                results.insert(result.id, result);
            }
        }
        for vertex in &graph.vertices {
            for edge in &vertex.inputs {
                let result = results[&edge.source];
                edges.push(SerializedJobEdge {
                    source: result.producer.to_string(),
                    target: vertex.id.to_string(),
                    data_set_id: Some(result.id),
                    distribution_pattern: match edge.distribution_pattern {
                        DistributionPattern::Pointwise => EdgeDistribution::Pointwise,
                        DistributionPattern::AllToAll => EdgeDistribution::AllToAll,
                    },
                    result_type: match result.result_type {
                        ResultPartitionType::Pipelined => PartitionType::Pipelined,
                        ResultPartitionType::PipelinedBounded => PartitionType::PipelinedBounded,
                        ResultPartitionType::Blocking => PartitionType::Blocking,
                    },
                    is_forward: edge.is_forward,
                    is_broadcast: edge.is_broadcast,
                    type_number: edge.type_number,
                    output_tag: edge.output_tag.clone(),
                });
            }
        }
        let file = Self {
            schema_version: JOB_GRAPH_SCHEMA_VERSION,
            job_id: Some(graph.job_id),
            job_name: graph.job_name.clone(),
            parallelism: None,
            vertices,
            edges,
            checkpoint: None,
            restore_savepoint_path: None,
            allow_non_restored_state: false,
            target_count: None,
            step_delay_ms: None,
            streaming_pipeline: None,
        };
        file.validate()?;
        Ok(file)
    }
}

fn validate_topology(graph: &JobGraph) -> Result<()> {
    graph.topologically_sorted_vertices()?;
    let consumed: HashSet<_> = graph
        .vertices
        .iter()
        .flat_map(|v| v.inputs.iter().map(|e| e.source))
        .collect();
    for vertex in &graph.vertices {
        if graph.vertices.len() > 1 && vertex.inputs.is_empty() && vertex.results.is_empty() {
            return Err(invalid(format!("isolated vertex '{}'", vertex.name)));
        }
        if vertex.results.iter().any(|r| !consumed.contains(&r.id)) {
            return Err(invalid(format!(
                "unconsumed data set on vertex '{}'",
                vertex.name
            )));
        }
    }
    Ok(())
}

pub struct JobGraphLoader;

impl JobGraphLoader {
    pub fn from_file(path: impl AsRef<Path>) -> Result<SerializedJobGraph> {
        let path = path.as_ref();
        let bytes = fs::read(path).map_err(|e| {
            RhError::new(
                ErrorCode::Io,
                format!("read JobGraph '{}': {e}", path.display()),
            )
        })?;
        Self::from_bytes(&bytes).map_err(|e| {
            RhError::new(
                e.code(),
                format!("JobGraph '{}': {}", path.display(), e.message),
            )
        })
    }

    pub fn from_json(json: &str) -> Result<SerializedJobGraph> {
        Self::from_bytes(json.as_bytes())
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<SerializedJobGraph> {
        if !bytes.trim_ascii_start().starts_with(b"{") {
            return Err(RhError::new(
                ErrorCode::Serialization,
                "invalid JobGraph JSON: expected an object",
            ));
        }
        let file: SerializedJobGraph = serde_json::from_slice(bytes).map_err(|e| {
            RhError::new(
                ErrorCode::Serialization,
                format!("invalid JobGraph JSON: {e}"),
            )
        })?;
        file.validate()?;
        Ok(file)
    }

    pub fn write_to_file(path: impl AsRef<Path>, graph: &SerializedJobGraph) -> Result<()> {
        graph.validate()?;
        let bytes = serde_json::to_vec_pretty(graph)
            .map_err(|e| RhError::new(ErrorCode::Serialization, e.to_string()))?;
        fs::write(path, bytes)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
