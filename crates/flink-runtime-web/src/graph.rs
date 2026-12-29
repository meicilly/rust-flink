//! The control plane stores edges on consumers and identifies inputs by data set.
//! The REST plan instead links each input to its producing job vertex.
use crate::{EmptyResponse, JobDetailsInfo, JobID};
use flink_core::{JobVertexID, KeyGroupRangeAssignment};
use flink_runtime_control::{DistributionPattern, JobGraph, ResultPartitionType};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct JobSubmissionOptions {
    pub parallelism: Option<u32>,
    #[serde(alias = "step_delay_ms", skip_serializing_if = "Option::is_none")]
    pub step_delay_ms: Option<u64>,
    pub from_savepoint: Option<String>,
    pub allow_non_restored_state: Option<bool>,
    pub dynamic_properties: Option<HashMap<String, String>>,
}

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

// Vertices in the default slot-sharing group share slots by subtask index.
pub(crate) fn required_slots(graph: &JobGraph) -> u32 {
    graph
        .vertices
        .iter()
        .map(|v| v.parallelism)
        .max()
        .unwrap_or(0)
}

pub(crate) fn parse_submission(body: &[u8]) -> Result<(JobGraph, JobSubmissionOptions)> {
    let json_error = |e| invalid(format!("Invalid JobGraph submission: {e}"));
    let mut body: Value = serde_json::from_slice(body).map_err(json_error)?;
    let (graph, mut options) = match body.as_object_mut().and_then(|obj| obj.remove("jobGraph")) {
        Some(graph) => (graph, serde_json::from_value(body).map_err(json_error)?),
        None => (body, JobSubmissionOptions::default()),
    };
    if !graph.is_object() {
        return Err(invalid("Expected a JobGraph object"));
    }
    // A bare runtime graph can carry the same source delay as a versioned
    // cluster job file. An explicit envelope option takes precedence.
    if let Some(value) = graph.get("step_delay_ms") {
        options.step_delay_ms = options
            .step_delay_ms
            .or(Option::deserialize(value).map_err(json_error)?);
    }
    let mut graph: JobGraph = serde_json::from_value(graph).map_err(json_error)?;
    validate_submission(&mut graph, &options)?;
    Ok((graph, options))
}

/// Apply and validate effective options for both direct and uploaded graphs.
pub(crate) fn validate_submission(
    graph: &mut JobGraph,
    options: &JobSubmissionOptions,
) -> Result<()> {
    if graph.job_name.trim().is_empty() || graph.vertices.is_empty() {
        return Err(invalid("JobGraph requires a name and at least one vertex"));
    }
    if options
        .from_savepoint
        .as_deref()
        .is_some_and(|path| path.trim().is_empty() || path.contains('\0'))
    {
        return Err(invalid("Invalid fromSavepoint"));
    }
    for vertex in &mut graph.vertices {
        if vertex.name.trim().is_empty() || vertex.parallelism == 0 {
            return Err(invalid("Expected a named vertex with positive parallelism"));
        }
        if let Some(p) = options.parallelism {
            vertex.parallelism = p;
        }
        KeyGroupRangeAssignment::check_parallelism_preconditions(vertex.parallelism as i32)?;
        if let Some(max) = vertex.max_parallelism {
            KeyGroupRangeAssignment::check_parallelism_preconditions(max as i32)?;
            if max < vertex.parallelism {
                return Err(invalid("Vertex parallelism exceeds max_parallelism"));
            }
        }
    }
    // Validate the effective graph before any backend mutation. This also
    // rejects duplicate IDs, bad producers, inconsistent forward edges and cycles.
    graph.topologically_sorted_vertices()?;
    Ok(())
}

#[derive(Serialize)]
pub(crate) struct JobPlan<'a> {
    pub(crate) plan: Plan<'a>,
}

#[derive(Serialize)]
pub(crate) struct Plan<'a> {
    jid: JobID,
    name: &'a str,
    #[serde(rename = "type")]
    job_type: &'static str,
    nodes: Vec<Node<'a>>,
}

#[derive(Serialize)]
struct Node<'a> {
    id: JobVertexID,
    parallelism: i64,
    operator: &'a str,
    operator_strategy: &'static str,
    description: String,
    inputs: Vec<Input<'a>>,
    optimizer_properties: EmptyResponse,
}

#[derive(Serialize)]
struct Input<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    output_tag: Option<&'a str>,
    num: usize,
    id: JobVertexID,
    ship_strategy: &'static str,
    exchange: &'static str,
}

impl<'a> Node<'a> {
    fn new(id: JobVertexID, name: &'a str, parallelism: i64) -> Self {
        // Flink renders the description as HTML in the plan viewer.
        let description = name
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('"', "&quot;")
            .replace('\\', "&#92;")
            .replace('\n', "<br/>");
        Self {
            id,
            parallelism,
            operator: name,
            operator_strategy: "",
            description,
            inputs: Vec::new(),
            optimizer_properties: EmptyResponse {},
        }
    }
}

impl<'a> JobPlan<'a> {
    pub(crate) fn for_job(
        details: &'a JobDetailsInfo,
        graph: Option<&'a JobGraph>,
    ) -> Result<Self> {
        match graph {
            Some(graph) => Self::from_graph(graph),
            None => Ok(Self::from_details(details)),
        }
    }

    fn new(jid: JobID, name: &'a str, nodes: Vec<Node<'a>>) -> Self {
        Self {
            plan: Plan {
                jid,
                name,
                job_type: "STREAMING",
                nodes,
            },
        }
    }

    pub(crate) fn from_graph(graph: &'a JobGraph) -> Result<Self> {
        let results: HashMap<_, _> = graph
            .vertices
            .iter()
            .flat_map(|v| &v.results)
            .map(|result| (result.id, result))
            .collect();
        let mut nodes = Vec::with_capacity(graph.vertices.len());
        for vertex in &graph.vertices {
            let mut node = Node::new(vertex.id, &vertex.name, vertex.parallelism.into());
            for (num, edge) in vertex.inputs.iter().enumerate() {
                let source = results.get(&edge.source).ok_or_else(|| {
                    RhError::new(
                        ErrorCode::Internal,
                        "Missing input data set in backend graph",
                    )
                })?;
                let ship_strategy = if edge.is_broadcast {
                    "BROADCAST"
                } else if edge.is_forward {
                    "FORWARD"
                } else {
                    match edge.distribution_pattern {
                        DistributionPattern::Pointwise => "POINTWISE",
                        DistributionPattern::AllToAll => "ALL_TO_ALL",
                    }
                };
                let exchange = match source.result_type {
                    ResultPartitionType::Pipelined => "pipelined",
                    ResultPartitionType::PipelinedBounded => "pipelined_bounded",
                    ResultPartitionType::Blocking => "blocking",
                };
                node.inputs.push(Input {
                    num,
                    output_tag: edge.output_tag.as_deref(),
                    id: source.producer,
                    ship_strategy,
                    exchange,
                });
            }
            nodes.push(node);
        }
        Ok(Self::new(graph.job_id, &graph.job_name, nodes))
    }

    pub(crate) fn from_details(details: &'a JobDetailsInfo) -> Self {
        // Legacy monitors expose only an ordered list of vertices. Infer a
        // chain in that order. A supplied JobGraph always takes precedence.
        let mut nodes = Vec::with_capacity(details.vertices.len());
        for (index, vertex) in details.vertices.iter().enumerate() {
            let mut node = Node::new(vertex.id, &vertex.name, vertex.parallelism);
            if index > 0 {
                let previous = &details.vertices[index - 1];
                node.inputs.push(Input {
                    num: 0,
                    output_tag: None,
                    id: previous.id,
                    ship_strategy: if previous.parallelism == vertex.parallelism {
                        "FORWARD"
                    } else {
                        "RESCALE"
                    },
                    exchange: "pipelined",
                });
            }
            nodes.push(node);
        }
        Self::new(details.jid, &details.name, nodes)
    }
}
