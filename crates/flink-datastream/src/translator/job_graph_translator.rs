//! Materialize the reachable transformations, then connect physical vertices.
//! Equivalent to StreamGraphTranslator and StreamingJobGraphGenerator in Flink.

use super::{
    JobGraphTranslationConfig, KeySelectorMetadata, OperatorConfig, OperatorKind, OperatorMetadata,
    RestartStrategy, StateMetadata, StreamPartitioner, VertexMetadata,
};
use crate::{
    invalid, state, watermark::Registry, RedistributionMode, Result, RhError, RuntimeExecutionMode,
    StateDeclaration, StreamEvent, WatermarkDeclaration, WatermarkSpec,
};
use flink_core::{
    IntermediateDataSetID, JavaHashCode, JobVertexID, KeyGroupRangeAssignment as Groups,
    OperatorID, StateKind,
};
use flink_runtime_control::{
    DistributionPattern, IntermediateDataSet, JobEdge, JobGraph, JobVertex, ResultPartitionType,
};
use rh_common_error::ErrorCode;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    any::Any,
    cell::RefCell,
    collections::{BTreeMap, HashMap, HashSet},
    rc::Rc,
};

#[derive(Default)]
pub(crate) struct Declarations {
    states: Vec<StateDeclaration>,
    watermarks: Vec<WatermarkSpec>,
    source_values: Option<Vec<u64>>,
}

impl Declarations {
    pub(crate) fn source<T: 'static>(events: &[StreamEvent<T>]) -> Result<Self> {
        let mut watermarks = Registry::default();
        for event in events {
            if let StreamEvent::Watermark(mark) = event {
                watermarks.register(mark.declaration())?;
            }
        }
        // Keep from_collection<T> unconstrained. V1 has no representation for
        // non-numeric records. Never truncate, partially encode or cast negatives.
        let source_values = events
            .iter()
            .filter_map(|event| match event {
                StreamEvent::Record(value) => Some(value as &dyn Any),
                _ => None,
            })
            .map(|value| {
                value
                    .downcast_ref::<u64>()
                    .copied()
                    .or_else(|| value.downcast_ref::<u32>().copied().map(u64::from))
                    .or_else(|| value.downcast_ref::<i64>().and_then(|&n| n.try_into().ok()))
                    .or_else(|| value.downcast_ref::<i32>().and_then(|&n| n.try_into().ok()))
            })
            .collect();
        Ok(Self {
            watermarks: watermarks.into_specs(),
            source_values,
            ..Self::default()
        })
    }

    pub(crate) fn process(states: Vec<StateDeclaration>, watermarks: Vec<WatermarkSpec>) -> Self {
        Self {
            states,
            watermarks,
            source_values: None,
        }
    }
}

/// This DAG lives alongside the single-use local plans. Sharing is by node
/// identity, so two distinct transformations with identical names stay distinct.
pub(crate) struct Transformation {
    kind: OperatorKind,
    implementation: &'static str,
    inputs: Vec<Rc<Transformation>>,
    pub(crate) config: RefCell<OperatorConfig>,
    pub(crate) key_selector: Option<KeySelectorMetadata>,
    describe: Box<dyn Fn() -> Result<Declarations>>,
}

impl Transformation {
    pub(crate) fn new(
        kind: OperatorKind,
        implementation: &'static str,
        inputs: Vec<Rc<Self>>,
    ) -> Self {
        Self {
            kind,
            implementation,
            inputs,
            config: RefCell::default(),
            key_selector: None,
            describe: Box::new(|| Ok(Declarations::default())),
        }
    }

    /// Inspect records and uses_* declarations only when translating. The plan
    /// owns the value and can still move a non-Clone callback into the runner.
    pub(crate) fn inspect<T: 'static>(
        &mut self,
        value: T,
        describe: impl Fn(&T) -> Result<Declarations> + 'static,
    ) -> impl FnOnce() -> Result<T> {
        let value = Rc::new(value);
        let view = Rc::downgrade(&value);
        self.describe = Box::new(move || {
            let value = view
                .upgrade()
                .ok_or_else(|| invalid("upstream already executed"))?;
            describe(&value)
        });
        move || Rc::try_unwrap(value).map_err(|_| invalid("execution during translation"))
    }

    fn metadata(&self, position: usize, config: &OperatorConfig) -> Result<OperatorMetadata> {
        let declarations = (self.describe)()?;
        let mut states: Vec<_> = state::declarations(declarations.states)?
            .values()
            .map(|d| StateMetadata {
                name: d.name.clone(),
                kind: d.kind,
                redistribution_mode: d.redistribution_mode,
                redistribution_strategy: d.redistribution_strategy,
            })
            .collect();
        states.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        if self.kind == OperatorKind::Reduce {
            // StreamGroupedReduceOperator uses a keyed ValueState.
            states.push(StateMetadata {
                name: "_op_state".into(),
                kind: StateKind::Value,
                redistribution_mode: RedistributionMode::None,
                redistribution_strategy: None,
            });
        }
        let mut watermarks = Registry::default();
        for spec in declarations.watermarks {
            watermarks.register(spec)?;
        }
        if config.watermark_strategy.is_some() {
            watermarks.register(WatermarkDeclaration::event_time().into())?;
        }
        // Operator IDs are independent of JobID, parallelism, and chaining.
        let id = config
            .id
            .unwrap_or_else(|| OperatorID::from_parts(self.kind as u64 + 1, position as u64));
        Ok(OperatorMetadata {
            id,
            name: config
                .name
                .clone()
                .unwrap_or_else(|| format!("{:?}", self.kind)),
            kind: self.kind,
            implementation: self.implementation.into(),
            states,
            watermarks: watermarks.into_specs(),
            watermark_strategy: config.watermark_strategy.clone(),
            source_values: declarations.source_values,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobGraphTranslator {
    pub config: JobGraphTranslationConfig,
}

/// Runtime topology and the corresponding portable DataStream declarations.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TranslatedJobGraph {
    pub job_graph: JobGraph,
    pub execution_mode: RuntimeExecutionMode,
    pub config: JobGraphTranslationConfig,
    pub vertices: BTreeMap<JobVertexID, VertexMetadata>,
    pub partitioners: BTreeMap<IntermediateDataSetID, StreamPartitioner>,
}

impl JobGraphTranslator {
    pub fn new(config: impl Into<JobGraphTranslationConfig>) -> Self {
        Self {
            config: config.into(),
        }
    }

    pub(crate) fn translate(
        &self,
        execution_mode: RuntimeExecutionMode,
        parallelism: usize,
        roots: &[Rc<Transformation>],
    ) -> Result<TranslatedJobGraph> {
        let mut config = self.config.clone();
        let default = match config.default_parallelism {
            Some(p) => p,
            None => u32::try_from(parallelism).map_err(|_| invalid("parallelism exceeds u32"))?,
        };
        config.default_parallelism = Some(default);
        config.validate()?;
        let mut plan = TranslatedJobGraph {
            job_graph: JobGraph {
                job_id: config.job_id,
                job_name: config.job_name.clone(),
                vertices: Vec::new(),
            },
            execution_mode,
            config,
            vertices: BTreeMap::new(),
            partitioners: BTreeMap::new(),
        };

        // Stable postorder from registered sinks. Count all consumers before
        // deciding whether an operator can be fused into its predecessor.
        let mut consumers = HashMap::new();
        let mut ordered = Vec::new();
        let mut pending: Vec<_> = roots.iter().rev().map(|root| (root, false)).collect();
        while let Some((node, visited)) = pending.pop() {
            if visited {
                ordered.push(node);
                continue;
            }
            let count = consumers.entry(Rc::as_ptr(node)).or_insert(0_usize);
            *count += 1;
            if *count == 1 {
                pending.push((node, true));
                pending.extend(node.inputs.iter().rev().map(|input| (input, false)));
            }
        }

        let mut indices = HashMap::new();
        for (position, node) in ordered.into_iter().enumerate() {
            let inputs: Vec<_> = node
                .inputs
                .iter()
                .map(|input| indices[&Rc::as_ptr(input)])
                .collect();
            let single_consumer =
                node.inputs.len() == 1 && consumers[&Rc::as_ptr(&node.inputs[0])] == 1;
            let index = plan.add_operator(node, position, &inputs, single_consumer, default)?;
            indices.insert(Rc::as_ptr(node), index);
        }
        plan.validate()?;
        Ok(plan)
    }
}

impl TranslatedJobGraph {
    fn add_operator(
        &mut self,
        node: &Transformation,
        position: usize,
        inputs: &[usize],
        single_consumer: bool,
        default: u32,
    ) -> Result<usize> {
        let config = node.config.borrow().clone();
        let operator = node.metadata(position, &config)?;
        let parallelism = config.parallelism.unwrap_or(default);
        let max = match config.max_parallelism.or(self.config.max_parallelism) {
            Some(max) => max,
            None => Groups::compute_default_max_parallelism(parallelism as i32)? as u32,
        };
        let vertices = &mut self.job_graph.vertices;
        let input_group = |i: &usize| &self.vertices[&vertices[*i].id].slot_sharing_group;
        let inherited = inputs
            .first()
            .map(input_group)
            .filter(|group| inputs.iter().all(|i| input_group(i) == *group));
        let group = config
            .slot_sharing_group
            .unwrap_or_else(|| inherited.unwrap_or(&self.config.slot_sharing_group).clone());

        if self.config.operator_chaining
            && single_consumer
            && node.key_selector.is_none()
            && node.kind != OperatorKind::Sink
            && node.inputs[0].kind != OperatorKind::Source
        {
            let upstream = &mut vertices[inputs[0]];
            let metadata = self
                .vertices
                .get_mut(&upstream.id)
                .expect("translated upstream");
            if upstream.parallelism == parallelism
                && upstream.max_parallelism == Some(max)
                && metadata.slot_sharing_group == group
            {
                upstream.name.push_str(" -> ");
                upstream.name.push_str(&operator.name);
                upstream.operator_ids.push(operator.id);
                metadata.operators.push(operator);
                return Ok(inputs[0]);
            }
        }

        let id = JobVertexID::from_bytes(*operator.id.as_bytes());
        let mut vertex = JobVertex {
            id,
            name: operator.name.clone(),
            operator_ids: vec![operator.id],
            metadata: Default::default(),
            parallelism,
            max_parallelism: Some(max),
            inputs: Vec::new(),
            results: Vec::new(),
        };
        for (port, &upstream) in inputs.iter().enumerate() {
            let producer = &mut vertices[upstream];
            let partitioner = match &node.key_selector {
                Some(selector) => StreamPartitioner::KeyBy {
                    selector: selector.clone(),
                    parallelism,
                    max_parallelism: max,
                },
                None if producer.parallelism == parallelism => StreamPartitioner::Forward,
                None => StreamPartitioner::Rebalance,
            };
            // Flink uses 0 for a unary input and 1, 2 for a two-input transformation.
            let type_number = if inputs.len() == 1 {
                0
            } else {
                port as u32 + 1
            };
            let data_set = IntermediateDataSetID::from_parts(position as u64, type_number.into());
            let forward = partitioner == StreamPartitioner::Forward;
            producer.results.push(IntermediateDataSet {
                id: data_set,
                producer: producer.id,
                result_type: match self.execution_mode {
                    RuntimeExecutionMode::Streaming => ResultPartitionType::PipelinedBounded,
                    RuntimeExecutionMode::Batch => ResultPartitionType::Blocking,
                },
            });
            vertex.inputs.push(JobEdge {
                output_tag: None,
                source: data_set,
                target: id,
                distribution_pattern: if forward {
                    DistributionPattern::Pointwise
                } else {
                    DistributionPattern::AllToAll
                },
                is_broadcast: false,
                is_forward: forward,
                type_number,
            });
            self.partitioners.insert(data_set, partitioner);
        }
        let metadata = VertexMetadata {
            slot_sharing_group: group,
            operators: vec![operator],
        };
        if self.vertices.insert(id, metadata).is_some() {
            return Err(invalid("duplicate operator or job vertex ID"));
        }
        vertices.push(vertex);
        Ok(vertices.len() - 1)
    }
}

impl StreamPartitioner {
    /// Route an already extracted key, using the same assignment as the
    /// runtime scheduler and keyed state backends, including after restore.
    pub fn partition_for_key<K: JavaHashCode + ?Sized>(&self, key: &K) -> Result<u32> {
        let Self::KeyBy {
            max_parallelism,
            parallelism,
            ..
        } = self
        else {
            return Err(invalid("expected a KeyBy edge"));
        };
        Ok(Groups::assign_key_to_parallel_operator(
            key,
            *max_parallelism as i32,
            *parallelism as i32,
        )? as u32)
    }
}

fn check_text(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() || value.contains('\0') {
        return Err(invalid(format!("invalid {field}")));
    }
    Ok(())
}

impl JobGraphTranslationConfig {
    pub fn validate(&self) -> Result<()> {
        check_text(&self.job_name, "job name")?;
        check_text(&self.slot_sharing_group, "slot sharing group")?;
        for p in [self.default_parallelism, self.max_parallelism]
            .into_iter()
            .flatten()
        {
            Groups::check_parallelism_preconditions(p as i32)?;
        }
        if let Some(path) = &self.restore_savepoint_path {
            check_text(path, "savepoint path")?;
        }
        if let Some(checkpoint) = &self.checkpoint {
            if checkpoint.interval_ms == 0 || checkpoint.timeout_ms == Some(0) {
                return Err(invalid("checkpoint interval and timeout must be positive"));
            }
            if let Some(storage) = &checkpoint.storage {
                check_text(storage, "checkpoint storage")?;
            }
        }
        if matches!(
            self.restart_strategy,
            RestartStrategy::FixedDelay { attempts: 0, .. }
        ) {
            return Err(invalid("restart attempts must be positive"));
        }
        Ok(())
    }
}

impl OperatorMetadata {
    fn validate(&self, registry: &mut Registry) -> Result<()> {
        check_text(&self.name, "operator name")?;
        if self.kind != OperatorKind::Source
            && (self.source_values.is_some() || self.watermark_strategy.is_some())
        {
            return Err(invalid(
                "only a source can define values or a watermark strategy",
            ));
        }
        if let Some(strategy) = &self.watermark_strategy {
            if strategy.out_of_orderness_ms > i64::MAX as u64 || strategy.idle_timeout_ms == Some(0)
            {
                return Err(invalid("invalid watermark delay or idle timeout"));
            }
            if let Some(alignment) = &strategy.alignment {
                if !alignment.params()?.is_enabled() {
                    return Err(invalid("watermark drift must be less than i64::MAX"));
                }
            }
        }
        for spec in &self.watermarks {
            registry.register(spec.clone())?;
        }
        Ok(())
    }
}

impl TranslatedJobGraph {
    /// Check the native DAG and the links from physical IDs to the portable
    /// declarations. Also suitable for plans received through serde.
    pub fn validate(&self) -> Result<()> {
        self.config.validate()?;
        let graph = &self.job_graph;
        if graph.vertices.is_empty() {
            return Err(invalid("no transformations to translate"));
        }
        if graph.job_id != self.config.job_id
            || graph.job_name != self.config.job_name
            || graph.vertices.len() != self.vertices.len()
        {
            return Err(invalid("inconsistent JobGraph metadata"));
        }
        graph.topologically_sorted_vertices()?;
        let mut groups = HashMap::new();
        let mut operators = HashSet::new();
        let mut consumed = HashSet::new();
        let mut registry = Registry::default();
        for vertex in &graph.vertices {
            check_text(&vertex.name, "vertex name")?;
            Groups::check_parallelism_preconditions(vertex.parallelism as i32)?;
            if let Some(max) = vertex.max_parallelism {
                Groups::check_parallelism_preconditions(max as i32)?;
                if max < vertex.parallelism {
                    return Err(invalid("max_parallelism below vertex parallelism"));
                }
            }
            let metadata = self
                .vertices
                .get(&vertex.id)
                .ok_or_else(|| invalid("missing vertex metadata"))?;
            check_text(&metadata.slot_sharing_group, "slot sharing group")?;
            let width = groups.entry(&metadata.slot_sharing_group).or_insert(0);
            *width = vertex.parallelism.max(*width);
            if vertex.operator_ids.is_empty()
                || !vertex
                    .operator_ids
                    .iter()
                    .copied()
                    .eq(metadata.operators.iter().map(|op| op.id))
            {
                return Err(invalid("inconsistent operator chain"));
            }
            for operator in &metadata.operators {
                if !operators.insert(operator.id) {
                    return Err(invalid("duplicate operator ID"));
                }
                operator.validate(&mut registry)?;
            }
            let arity = match metadata.operators[0].kind {
                OperatorKind::Source => 0,
                OperatorKind::TwoInputProcess => 2,
                _ => 1,
            };
            if vertex.inputs.len() != arity
                || (graph.vertices.len() > 1
                    && vertex.inputs.is_empty()
                    && vertex.results.is_empty())
            {
                return Err(invalid("invalid input count or isolated vertex"));
            }
            for (port, edge) in vertex.inputs.iter().enumerate() {
                let partitioner = self
                    .partitioners
                    .get(&edge.source)
                    .ok_or_else(|| invalid("missing edge partitioner"))?;
                if let StreamPartitioner::KeyBy {
                    selector,
                    parallelism,
                    max_parallelism,
                } = partitioner
                {
                    check_text(&selector.name, "key selector")?;
                    check_text(&selector.key_type, "key type")?;
                    if *parallelism != vertex.parallelism
                        || Some(*max_parallelism) != vertex.max_parallelism
                    {
                        return Err(invalid("key group layout does not match target"));
                    }
                }
                let forward = *partitioner == StreamPartitioner::Forward;
                let type_number = if arity == 1 { 0 } else { port as u32 + 1 };
                if !consumed.insert(edge.source)
                    || edge.type_number != type_number
                    || edge.is_broadcast
                    || edge.is_forward != forward
                    || (edge.distribution_pattern == DistributionPattern::Pointwise) != forward
                {
                    return Err(invalid("invalid edge or partitioner"));
                }
            }
        }
        if consumed.len() != self.partitioners.len()
            || graph
                .vertices
                .iter()
                .flat_map(|v| &v.results)
                .any(|data| !consumed.contains(&data.id))
        {
            return Err(invalid("unconsumed intermediate data set or partitioner"));
        }
        let slots = groups
            .values()
            .try_fold(0_u32, |n, width| n.checked_add(*width))
            .ok_or_else(|| invalid("slot count overflow"))?;
        Groups::check_parallelism_preconditions(slots as i32)
    }

    /// Project to the cluster's strict schema v1, with vertex IDs as edge
    /// endpoints. Keep the full serde plan separately for UDF binding,
    /// partitioner selection, watermark coordination and recovery settings.
    /// The v1 runner defaults to sum and uses a counter for nonnumeric sources.
    pub fn to_submission_json(&self) -> Result<String> {
        self.validate()?;
        let mut vertices = Vec::new();
        let mut results = HashMap::new();
        for vertex in &self.job_graph.vertices {
            let metadata = &self.vertices[&vertex.id];
            vertices.push(json!({
                "id": vertex.id,
                "name": vertex.name,
                "operator_ids": vertex.operator_ids,
                "parallelism": vertex.parallelism,
                "max_parallelism": vertex.max_parallelism,
                "slot_sharing_group": metadata.slot_sharing_group,
                "values": metadata.operators[0].source_values,
            }));
            results.extend(vertex.results.iter().map(|data| (data.id, data)));
        }
        let mut edges = Vec::new();
        for edge in self
            .job_graph
            .vertices
            .iter()
            .flat_map(|vertex| &vertex.inputs)
        {
            let data = results[&edge.source];
            edges.push(json!({
                "source": data.producer,
                "target": edge.target,
                "data_set_id": edge.source,
                "type_number": edge.type_number,
                "is_forward": edge.is_forward,
                "is_broadcast": edge.is_broadcast,
                "distribution_pattern": match edge.distribution_pattern {
                    DistributionPattern::Pointwise => "POINTWISE",
                    DistributionPattern::AllToAll => "ALL_TO_ALL",
                },
                "result_type": match data.result_type {
                    ResultPartitionType::Pipelined => "PIPELINED",
                    ResultPartitionType::PipelinedBounded => "PIPELINED_BOUNDED",
                    ResultPartitionType::Blocking => "BLOCKING",
                },
            }));
        }
        let checkpoint = self.config.checkpoint.as_ref().map(|c| {
            json!({
                "enabled": true, "interval_ms": c.interval_ms, "timeout_ms": c.timeout_ms,
            })
        });
        serde_json::to_string(&json!({
            "schema_version": 1,
            "job_id": self.job_graph.job_id,
            "job_name": self.job_graph.job_name,
            "parallelism": self.config.default_parallelism,
            "vertices": vertices,
            "edges": edges,
            "checkpoint": checkpoint,
            "restore_savepoint_path": self.config.restore_savepoint_path,
            "allow_non_restored_state": self.config.allow_non_restored_state,
        }))
        .map_err(|e| RhError::new(ErrorCode::Serialization, e.to_string()))
    }
}
