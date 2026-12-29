//! Native numeric graphs reduce one checkpointed partial per slot. Mixed graphs
//! also consume slot positions at barriers. Streaming jobs deploy paired source
//! and keyed subtasks and publish their own aggregates before completion.
mod sql;

use crate::{JobCheckpointConfig, SerializedJobGraph, SerializedJobVertex, VertexOperator};
use flink_core::{JobID, JobVertexID, KeyGroupRangeAssignment, OperatorID};
use flink_runtime_control::{
    jvm_worker::JvmOperatorMetadata, DistributedApplication, DistributedClusterClient,
    DistributedJobReport, DistributedJobSpec, DistributionPattern, JobGraph, JobStatus, StopMode,
    StreamingPipeline,
};
use flink_runtime_web::JobSubmissionOptions;
use rh_common_error::{ErrorCode, Result, RhError};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
    path::PathBuf,
};

pub struct JobGraphExecution {
    pub(crate) graph: JobGraph,
    pub(crate) spec: DistributedJobSpec,
    pub(crate) streaming_pipeline: Option<StreamingPipeline>,
    pub(crate) checkpoint: Option<JobCheckpointConfig>,
    pub(crate) restore_savepoint_path: Option<PathBuf>,
    pub(crate) allow_non_restored_state: bool,
    pub(crate) stages: Vec<Stage>,
    pub(crate) counter_target: u64,
}

pub(crate) struct Stage {
    pub vertex: usize,
    pub first_slot: u32,
    slot_sharing_group: Option<String>,
    pub operator: VertexOperator,
    pub worker: Option<JvmOperatorMetadata>,
    pub records: Option<SourceRecords>,
    pub projection: Option<sql::Projection>,
}

impl Stage {
    pub fn has_timers(&self) -> bool {
        self.worker.as_ref().is_some_and(|w| {
            matches!(
                w.operator_kind.as_str(),
                "process" | "keyed_process" | "keyed_broadcast_process"
            )
        })
    }
}

pub(crate) enum SourceRecords {
    Values(Vec<u64>),
    Bytes(Vec<Vec<u8>>),
}

impl SourceRecords {
    // The bridge encodes fromData as a JSON array. Strings are already the
    // worker's UTF-8 payload, while structured values retain their JSON form.
    fn parse(json: &str, json_strings: bool) -> Result<Self> {
        let items: Vec<Value> = serde_json::from_str(json)
            .map_err(|e| RhError::new(ErrorCode::Config, format!("invalid m16.elements: {e}")))?;
        if let Some(values) = items.iter().map(Value::as_u64).collect::<Option<_>>() {
            return Ok(Self::Values(values));
        }
        Ok(Self::Bytes(
            items
                .into_iter()
                .map(|item| match item {
                    Value::String(text) if !json_strings => text.into_bytes(),
                    other => other.to_string().into_bytes(),
                })
                .collect(),
        ))
    }

    fn len(&self) -> usize {
        match self {
            Self::Values(values) => values.len(),
            Self::Bytes(values) => values.len(),
        }
    }

    pub(crate) fn payload(&self, index: usize) -> Option<Vec<u8>> {
        match self {
            Self::Values(values) => values.get(index).map(|n| n.to_string().into_bytes()),
            Self::Bytes(values) => values.get(index).cloned(),
        }
    }
}

impl JobGraphExecution {
    pub fn new(file: SerializedJobGraph, target_count: u64, step_delay_ms: u64) -> Result<Self> {
        let graph = file.to_job_graph()?;
        let counter_target = if file.streaming_pipeline.is_some() {
            0
        } else {
            file.target_count.unwrap_or(target_count)
        };
        let mut plan = Self::build(
            graph,
            Some(file.vertices),
            counter_target,
            file.step_delay_ms.unwrap_or(step_delay_ms),
        )?;
        plan.streaming_pipeline = file.streaming_pipeline;
        plan.checkpoint = file.checkpoint.filter(|c| c.enabled);
        plan.with_restore(file.restore_savepoint_path, file.allow_non_restored_state)
    }

    /// The monitor has already applied submission parallelism, including any
    /// operator-specific overrides made by the JAR's main method.
    pub fn from_job_graph(
        graph: JobGraph,
        options: &JobSubmissionOptions,
        target_count: u64,
        step_delay_ms: u64,
    ) -> Result<Self> {
        Self::build(
            graph,
            None,
            target_count,
            options.step_delay_ms.unwrap_or(step_delay_ms),
        )?
        .with_restore(
            options.from_savepoint.as_ref().map(PathBuf::from),
            options.allow_non_restored_state.unwrap_or_default(),
        )
    }

    fn with_restore(
        mut self,
        path: Option<PathBuf>,
        allow_non_restored_state: bool,
    ) -> Result<Self> {
        if let Some(path) = &path {
            check_local_path(path)?;
        }
        self.restore_savepoint_path = path;
        self.allow_non_restored_state = allow_non_restored_state;
        Ok(self)
    }

    /// Slots are shared by subtask index within each group. Different groups
    /// occupy disjoint ranges, including when they have the same parallelism.
    fn build(
        graph: JobGraph,
        mut configs: Option<Vec<SerializedJobVertex>>,
        counter_target: u64,
        step_delay_ms: u64,
    ) -> Result<Self> {
        if graph.vertices.is_empty() {
            return Err(RhError::new(ErrorCode::Config, "empty JobGraph"));
        }
        let mut groups = BTreeMap::new();
        let mut vertices = HashMap::new();
        let mut configs = configs.iter_mut().flatten();
        for (index, vertex) in graph.vertices.iter().enumerate() {
            KeyGroupRangeAssignment::check_parallelism_preconditions(vertex.parallelism as i32)?;
            let (group, operator, values) = match configs.next() {
                Some(c) => (
                    c.slot_sharing_group.as_deref().unwrap_or("default"),
                    c.operator,
                    c.values.take(),
                ),
                None => ("default", VertexOperator::default(), None),
            };
            let width = groups.entry(group).or_insert(0);
            *width = vertex.parallelism.max(*width);
            vertices.insert(vertex.id, (index, group, operator, values));
        }
        let mut slots = 0;
        for width in groups.values_mut() {
            let first = slots;
            slots += *width;
            KeyGroupRangeAssignment::check_parallelism_preconditions(slots as i32)?;
            *width = first;
        }
        // With explicit source records the distributed counter is a position
        // cursor. Its per-slot progress already participates in native barriers.
        let mut steps = 0;
        let mut stages = Vec::with_capacity(graph.vertices.len());
        let mut producers = HashMap::new();
        for vertex in graph.topologically_sorted_vertices()? {
            let (index, group, operator, values) = vertices.remove(&vertex.id).unwrap();
            let worker = JvmOperatorMetadata::from_metadata(&vertex.metadata)?;
            let input = vertex
                .inputs
                .first()
                .and_then(|e| producers.get(&e.source).copied());
            let projection = sql::Projection::parse(vertex, input)?;
            for result in &vertex.results {
                producers.insert(result.id, vertex);
            }
            let mut records = values.map(SourceRecords::Values);
            if vertex.inputs.is_empty() {
                if records.is_none() {
                    records = vertex
                        .metadata
                        .get("m16.elements")
                        .map(|json| {
                            SourceRecords::parse(
                                json,
                                matches!(
                                    vertex
                                        .metadata
                                        .get("m16.output_encoding")
                                        .map(String::as_str),
                                    Some("json" | "flink" | "java")
                                ),
                            )
                        })
                        .transpose()?;
                }
                if records.is_none() {
                    records = sql::values(vertex)?;
                }
                let length = match &records {
                    Some(items) => items.len().div_ceil(vertex.parallelism as usize) as u64,
                    None if worker.as_ref().is_some_and(|w| w.operator_kind == "source") => 1,
                    None => counter_target,
                };
                steps = steps.max(length);
            }
            stages.push(Stage {
                vertex: index,
                first_slot: groups[group],
                slot_sharing_group: (group != "default").then(|| group.to_owned()),
                operator,
                worker,
                records,
                projection,
            });
        }
        let spec = DistributedJobSpec {
            job_id: graph.job_id,
            name: graph.job_name.clone(),
            parallelism: slots,
            target_count: steps,
            step_delay_ms,
        };
        Ok(Self {
            graph,
            spec,
            streaming_pipeline: None,
            stages,
            counter_target,
            checkpoint: None,
            restore_savepoint_path: None,
            allow_non_restored_state: false,
        })
    }

    pub fn job_graph(&self) -> &JobGraph {
        &self.graph
    }

    pub(crate) async fn submit(&self, client: &DistributedClusterClient) -> Result<JobID> {
        match &self.streaming_pipeline {
            Some(pipeline) => {
                client
                    .submit_streaming_job(self.spec.clone(), pipeline.clone())
                    .await
            }
            None => client.submit_job(self.spec.clone()).await,
        }
    }

    /// Persist generated vertex, data set and job IDs along with the execution
    /// settings that aren't part of the runtime JobGraph.
    pub(crate) fn serialized(&self) -> Result<SerializedJobGraph> {
        let mut file = SerializedJobGraph::from_job_graph(&self.graph)?;
        file.streaming_pipeline.clone_from(&self.streaming_pipeline);
        file.target_count = self
            .streaming_pipeline
            .is_none()
            .then_some(self.counter_target);
        file.step_delay_ms = Some(self.spec.step_delay_ms);
        file.checkpoint.clone_from(&self.checkpoint);
        file.restore_savepoint_path
            .clone_from(&self.restore_savepoint_path);
        file.allow_non_restored_state = self.allow_non_restored_state;
        for stage in &self.stages {
            let vertex = &mut file.vertices[stage.vertex];
            vertex.operator = stage.operator;
            vertex
                .slot_sharing_group
                .clone_from(&stage.slot_sharing_group);
            if let Some(SourceRecords::Values(values)) = &stage.records {
                vertex.values = Some(values.clone());
            }
        }
        Ok(file)
    }

    pub fn has_jvm_worker_vertices(&self) -> bool {
        self.stages.iter().any(|stage| stage.worker.is_some())
    }

    pub(crate) fn has_timers(&self) -> bool {
        self.stages.iter().any(Stage::has_timers)
    }

    pub fn required_slots(&self) -> u32 {
        self.spec.parallelism
    }

    pub(crate) fn checkpoint_vertices(&self) -> Vec<(JobVertexID, std::ops::Range<usize>)> {
        let mut vertices: Vec<_> = self
            .stages
            .iter()
            .map(|stage| {
                let vertex = &self.graph.vertices[stage.vertex];
                let start = stage.first_slot as usize;
                (vertex.id, start..start + vertex.parallelism as usize)
            })
            .collect();
        // The monitor charges a shared slot's bytes to its first vertex.
        // Streaming state belongs to the keyed stage, including on restore.
        if self.streaming_pipeline.is_some() {
            vertices.reverse();
        }
        vertices
    }

    pub(crate) fn source_operator(&self) -> Option<OperatorID> {
        self.graph.vertices[self.stages[0].vertex]
            .operator_ids
            .first()
            .copied()
    }

    /// Bind the stateful source stage to the single-application JobMaster.
    /// Preserve explicit vertex/operator IDs for existing application savepoints.
    pub fn distributed_application(&self) -> DistributedApplication {
        let mut graph = self.spec.job_graph();
        let source = &self.graph.vertices[self.stages[0].vertex];
        if self.graph.vertices.len() == 1 {
            graph.vertices[0] = source.clone();
            graph.vertices[0].operator_ids.truncate(1);
        } else if let Some(operator) = self.source_operator() {
            graph.vertices[0].operator_ids = vec![operator];
        }
        DistributedApplication {
            graph,
            restore_savepoint_path: self.restore_savepoint_path.clone(),
            allow_non_restored_state: self.allow_non_restored_state,
        }
    }

    /// Execute after all partials have arrived (also true for a draining stop).
    /// Track partition vectors directly so a large all-to-all exchange does
    /// not materialize a quadratic number of channels.
    pub(crate) fn finish(&self, report: &mut DistributedJobReport) {
        if self.streaming_pipeline.is_some() {
            return;
        }
        if report.stop_mode == Some(StopMode::Suspend) {
            // Some workers can finish before a non-draining savepoint. Their
            // partials alone do not constitute an end-of-input for the DAG.
            report.outputs.clear();
            return;
        }
        if report.status != JobStatus::Finished || report.outputs.is_empty() {
            return;
        }
        let mut results = HashMap::new();
        let mut sinks = BTreeMap::new();
        let mut partials: HashMap<JobVertexID, Vec<Option<u64>>> = HashMap::new();
        for stage in &self.stages {
            let vertex = &self.graph.vertices[stage.vertex];
            let width = vertex.parallelism as usize;
            let mut values = vec![None; width];
            if vertex.inputs.is_empty() {
                for index in 0..vertex.parallelism {
                    let partial = report.outputs[&(stage.first_slot + index)];
                    let subtask = index as usize;
                    if let Some(records) = &stage.records {
                        // A draining stop may have processed only a prefix.
                        // The native source returns 1 + ... + n for n steps.
                        let steps = ((8 * u128::from(partial) + 1).isqrt() - 1) / 2;
                        for i in (subtask..records.len()).step_by(width).take(steps as usize) {
                            // A native report has only numeric partials. Count
                            // opaque records without attempting to parse them.
                            let value = match records {
                                SourceRecords::Values(values) => values[i],
                                SourceRecords::Bytes(_) => 1,
                            };
                            stage.operator.accept(&mut values[subtask], value);
                        }
                    } else {
                        // A longer explicit source may share this slot.
                        let target = u128::from(self.counter_target);
                        let limit = target * (target + 1) / 2;
                        let partial = u128::from(partial).min(limit) as u64;
                        stage.operator.accept(&mut values[subtask], partial);
                    }
                }
            }
            for edge in &vertex.inputs {
                let input = &partials[&results[&edge.source]];
                if edge.is_broadcast {
                    // Every target receives the same group of partials.
                    // Reduce it once, even for a large fan-out.
                    let mut group = None;
                    for value in input.iter().flatten() {
                        stage.operator.accept(&mut group, *value);
                    }
                    if let Some(group) = group {
                        for target in &mut values {
                            stage.operator.merge(target, group);
                        }
                    }
                    continue;
                }
                for (i, &value) in input.iter().enumerate() {
                    let Some(value) = value else { continue };
                    // One partial per nonempty upstream partition. Pointwise
                    // rescale uses Flink's contiguous partition ranges.
                    let target = partition(edge.distribution_pattern, i, input.len(), width);
                    stage.operator.accept(&mut values[target], value);
                }
            }
            if vertex.results.is_empty() {
                for value in values {
                    sinks.insert(sinks.len() as u32, value.unwrap_or_default());
                }
            } else {
                for result in &vertex.results {
                    results.insert(result.id, vertex.id);
                }
                partials.insert(vertex.id, values);
            }
        }
        report.outputs = sinks;
    }
}

pub(crate) fn partition(
    pattern: DistributionPattern,
    i: usize,
    upstream: usize,
    width: usize,
) -> usize {
    match pattern {
        DistributionPattern::AllToAll => i % width,
        DistributionPattern::Pointwise if upstream < width => (i * width).div_ceil(upstream),
        DistributionPattern::Pointwise => ((i + 1) * width).div_ceil(upstream) - 1,
    }
}

impl VertexOperator {
    pub(crate) fn accept(self, acc: &mut Option<u64>, value: u64) {
        self.merge(acc, if self == Self::Count { 1 } else { value });
    }

    fn merge(self, acc: &mut Option<u64>, partial: u64) {
        *acc = Some(match self {
            Self::Sum | Self::Count => partial.wrapping_add(acc.unwrap_or(0)),
            Self::Min => partial.min(acc.unwrap_or(partial)),
            Self::Max => partial.max(acc.unwrap_or(partial)),
        });
    }
}

fn check_local_path(path: &std::path::Path) -> Result<()> {
    let text = path.to_string_lossy();
    if text.trim().is_empty()
        || text.contains('\0')
        || (text.contains("://") && !text.starts_with("file:///"))
    {
        return Err(RhError::new(
            ErrorCode::Config,
            "expected a local restore_savepoint_path",
        ));
    }
    Ok(())
}
