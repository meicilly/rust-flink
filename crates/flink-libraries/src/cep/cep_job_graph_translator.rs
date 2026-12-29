//! Translate a CEP definition without consuming its events or serializing Rust closures.
//! The full plan retains condition bindings, key groups and recovery settings. The
//! cluster's strict v1 submission format carries the scheduling topology only.
//!
//! ```
//! use flink_libraries::{CepTranslationConfig, Pattern, PatternStream, TranslatedCepJobGraph};
//! let stream = PatternStream::new(Pattern::<i32>::begin("open").next("close"))?;
//! let config = CepTranslationConfig::keyed("sessions", 4, "account_id", "i32");
//! let plan = stream.compile_to_job_graph(config)?;
//! let restored = TranslatedCepJobGraph::from_json(&plan.to_json()?)?;
//! assert_eq!(restored.job_graph.vertices[1].parallelism, 4);
//! # Ok::<(), rh_common_error::RhError>(())
//! ```

use super::{
    nfa::compile_states, pattern::Stage, CepContiguity, CepPatternStage, Pattern, PatternStream,
    State,
};
use flink_core::{
    IntermediateDataSetID, JavaHashCode, JobID, JobVertexID, KeyGroupRangeAssignment as Groups,
    OperatorID,
};
use flink_runtime_control::{
    DistributionPattern, IntermediateDataSet, JobEdge, JobGraph, JobVertex, ResultPartitionType,
};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

// State descriptor names used by Flink's CepOperator for checkpoint/savepoint restore.
const NFA_STATE_NAME: &str = "nfaStateName";
const EVENT_QUEUE_STATE_NAME: &str = "eventQueuesStateName";

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

fn serialization(error: serde_json::Error) -> RhError {
    RhError::new(ErrorCode::Serialization, error.to_string())
}

fn check_text(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() || value.contains('\0') {
        return Err(invalid(format!("invalid {field}")));
    }
    Ok(())
}

/// The deployed operator's pruning policy. Local operators retain their no-skip semantics.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum AfterMatchSkipStrategy {
    #[default]
    NoSkip,
    SkipToNext,
    SkipPastLastEvent,
    SkipToFirst(String),
    SkipToLast(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CepPatternSpec {
    pub stages: Vec<CepPatternStage>,
    /// Each name identifies the combined where/or predicate to bind at deployment.
    pub condition_stages: BTreeSet<String>,
    pub window_ms: Option<u64>,
    pub after_match_skip_strategy: AfterMatchSkipStrategy,
}

impl CepPatternSpec {
    /// Rebuild the pattern stages from a received plan, resolving each combined
    /// predicate by stage name. A missing binding must never become a wildcard.
    /// The plan carries the after-match policy separately. Local matching uses NoSkip.
    pub fn bind_conditions<T, F>(
        &self,
        mut resolve: impl FnMut(&str) -> Option<F>,
    ) -> Result<Pattern<T>>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        self.compile()?;
        let mut stages = Vec::with_capacity(self.stages.len());
        for spec in &self.stages {
            let mut stage = Stage {
                spec: spec.clone(),
                predicate: None,
            };
            if self.condition_stages.contains(&spec.name) {
                let predicate = resolve(&spec.name)
                    .ok_or_else(|| invalid(format!("missing CEP condition for '{}'", spec.name)))?;
                stage.predicate = Some(Arc::new(predicate));
            }
            stages.push(stage);
        }
        Ok(Pattern {
            stages,
            window: self.window_ms.map(Duration::from_millis),
            error: None,
        })
    }

    fn compile(&self) -> Result<Vec<State>> {
        let states = compile_states(self.stages.iter())?;
        if self.stages.first().map(|s| s.contiguity) != Some(CepContiguity::Next) {
            return Err(invalid("begin must use strict contiguity"));
        }
        let mut bindings = 0;
        for stage in &self.stages {
            check_text(&stage.name, "pattern name")?;
            bindings += usize::from(self.condition_stages.contains(&stage.name));
        }
        if bindings != self.condition_stages.len() {
            return Err(invalid("condition refers to an unknown pattern stage"));
        }
        if let AfterMatchSkipStrategy::SkipToFirst(name)
        | AfterMatchSkipStrategy::SkipToLast(name) = &self.after_match_skip_strategy
        {
            if !self.stages.iter().any(|stage| stage.name == *name) {
                return Err(invalid("skip strategy refers to an unknown pattern stage"));
            }
        }
        Ok(states)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CepKeySelector {
    pub name: String,
    pub key_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CepDistribution {
    NonKeyed,
    Keyed(CepKeySelector),
}

/// Physical partitioners are indexed by the producing intermediate data set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CepPartitioner {
    Forward,
    KeyBy {
        selector: CepKeySelector,
        parallelism: u32,
        max_parallelism: u32,
    },
}

impl CepPartitioner {
    /// Apply Flink's Java hashCode, Murmur hash and key-group assignment.
    pub fn partition_for_key<K: JavaHashCode + ?Sized>(&self, key: &K) -> Result<u32> {
        let Self::KeyBy {
            parallelism,
            max_parallelism,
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

    fn distribution_pattern(&self) -> DistributionPattern {
        match self {
            Self::Forward => DistributionPattern::Pointwise,
            Self::KeyBy { .. } => DistributionPattern::AllToAll,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CepWatermarkConfig {
    /// The operator drains its ordered event queue up to the minimum input watermark.
    EventTime {
        out_of_orderness_ms: u64,
        idle_timeout_ms: Option<u64>,
    },
    ProcessingTime,
}

impl Default for CepWatermarkConfig {
    fn default() -> Self {
        Self::EventTime {
            out_of_orderness_ms: 0,
            idle_timeout_ms: None,
        }
    }
}

impl CepWatermarkConfig {
    /// The timestamp at the out-of-orderness bound may still arrive.
    pub fn watermark_for_max_timestamp(&self, timestamp_ms: i64) -> Option<i64> {
        match self {
            Self::EventTime {
                out_of_orderness_ms,
                ..
            } => Some(
                timestamp_ms
                    .saturating_sub_unsigned(*out_of_orderness_ms)
                    .saturating_sub(1),
            ),
            Self::ProcessingTime => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CepCheckpointingMode {
    ExactlyOnce,
    AtLeastOnce,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CepDistributedCheckpointConfig {
    pub interval_ms: u64,
    pub timeout_ms: Option<u64>,
    pub mode: CepCheckpointingMode,
    pub storage: Option<String>,
}

impl CepDistributedCheckpointConfig {
    pub fn new(interval_ms: u64) -> Self {
        Self {
            interval_ms,
            timeout_ms: None,
            mode: CepCheckpointingMode::ExactlyOnce,
            storage: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CepTranslationConfig {
    pub job_id: JobID,
    pub job_name: String,
    pub parallelism: u32,
    pub max_parallelism: Option<u32>,
    pub distribution: CepDistribution,
    pub slot_sharing_group: String,
    pub watermark: CepWatermarkConfig,
    pub after_match_skip_strategy: AfterMatchSkipStrategy,
    pub late_data_output_tag: Option<String>,
    /// Supplying a tag enables the timed-out partial match handler.
    pub timeout_output_tag: Option<String>,
    /// None disables periodic checkpoints. Savepoint restore is independent.
    pub checkpoint: Option<CepDistributedCheckpointConfig>,
    pub restore_savepoint_path: Option<String>,
    pub allow_non_restored_state: bool,
}

impl Default for CepTranslationConfig {
    fn default() -> Self {
        Self::new("Flink CEP Job")
    }
}

impl CepTranslationConfig {
    pub fn new(job_name: impl Into<String>) -> Self {
        Self {
            job_id: JobID::new(),
            job_name: job_name.into(),
            parallelism: 1,
            max_parallelism: None,
            distribution: CepDistribution::NonKeyed,
            slot_sharing_group: "default".into(),
            watermark: CepWatermarkConfig::default(),
            after_match_skip_strategy: AfterMatchSkipStrategy::NoSkip,
            late_data_output_tag: None,
            timeout_output_tag: None,
            checkpoint: None,
            restore_savepoint_path: None,
            allow_non_restored_state: false,
        }
    }

    pub fn keyed(
        job_name: impl Into<String>,
        parallelism: u32,
        selector: impl Into<String>,
        key_type: impl Into<String>,
    ) -> Self {
        Self {
            parallelism,
            distribution: CepDistribution::Keyed(CepKeySelector {
                name: selector.into(),
                key_type: key_type.into(),
            }),
            ..Self::new(job_name)
        }
    }

    pub fn validate(&self) -> Result<()> {
        check_text(&self.job_name, "job name")?;
        check_text(&self.slot_sharing_group, "slot sharing group")?;
        Groups::check_parallelism_preconditions(self.parallelism as i32)?;
        if let Some(max) = self.max_parallelism {
            Groups::check_parallelism_preconditions(max as i32)?;
            if max < self.parallelism {
                return Err(invalid("max_parallelism below CEP parallelism"));
            }
        }
        match &self.distribution {
            CepDistribution::NonKeyed
                if self.parallelism != 1 || self.max_parallelism.is_some_and(|max| max != 1) =>
            {
                return Err(invalid(
                    "NonKeyed CEP requires parallelism and max_parallelism 1 to preserve global order",
                ));
            }
            CepDistribution::Keyed(selector) => {
                check_text(&selector.name, "key selector")?;
                check_text(&selector.key_type, "key type")?;
            }
            _ => {}
        }
        match self.watermark {
            CepWatermarkConfig::EventTime {
                out_of_orderness_ms,
                idle_timeout_ms,
            } if out_of_orderness_ms > i64::MAX as u64 || idle_timeout_ms == Some(0) => {
                return Err(invalid("invalid watermark delay or idle timeout"));
            }
            CepWatermarkConfig::ProcessingTime if self.late_data_output_tag.is_some() => {
                return Err(invalid("late data side output requires event time"));
            }
            _ => {}
        }
        if let Some(tag) = &self.late_data_output_tag {
            check_text(tag, "late data output tag")?;
        }
        if let Some(tag) = &self.timeout_output_tag {
            check_text(tag, "timeout output tag")?;
        }
        if let Some(path) = &self.restore_savepoint_path {
            check_text(path, "savepoint path")?;
        }
        if let Some(cp) = &self.checkpoint {
            if cp.interval_ms == 0 || cp.timeout_ms == Some(0) {
                return Err(invalid("checkpoint interval and timeout must be positive"));
            }
            if let Some(path) = &cp.storage {
                check_text(path, "checkpoint storage")?;
            }
        }
        Ok(())
    }

    fn max_parallelism(&self) -> Result<u32> {
        match self.max_parallelism {
            Some(max) => Ok(max),
            // Flink's forceNonParallel also fixes the rescaling limit.
            None if self.distribution == CepDistribution::NonKeyed => Ok(1),
            None => Ok(Groups::compute_default_max_parallelism(self.parallelism as i32)? as u32),
        }
    }

    fn input_partitioner(&self, max_parallelism: u32) -> CepPartitioner {
        match &self.distribution {
            CepDistribution::NonKeyed => CepPartitioner::Forward,
            CepDistribution::Keyed(selector) => CepPartitioner::KeyBy {
                selector: selector.clone(),
                parallelism: self.parallelism,
                max_parallelism,
            },
        }
    }

    fn operator_name(&self) -> &'static str {
        match self.distribution {
            CepDistribution::Keyed(_) => "CepOperator",
            CepDistribution::NonKeyed => "GlobalCepOperator",
        }
    }

    fn event_queue_state_name(&self) -> Option<&'static str> {
        matches!(self.watermark, CepWatermarkConfig::EventTime { .. })
            .then_some(EVENT_QUEUE_STATE_NAME)
    }
}

/// The operator IDs bind the NFA and its snapshot descriptors to the physical vertex.
/// Watermark, side-output and checkpoint settings live in the plan's shared config.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CepOperatorMetadata {
    pub vertex_id: JobVertexID,
    pub id: OperatorID,
    pub pattern: CepPatternSpec,
    pub nfa_states: Vec<State>,
    pub nfa_state_name: String,
    pub event_queue_state_name: Option<String>,
    pub timeout_handling: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TranslatedCepJobGraph {
    pub job_graph: JobGraph,
    pub config: CepTranslationConfig,
    pub operator: CepOperatorMetadata,
    pub partitioners: BTreeMap<IntermediateDataSetID, CepPartitioner>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CepJobGraphTranslator {
    pub config: CepTranslationConfig,
}

impl<T> Pattern<T> {
    pub fn compile_to_job_graph(
        &self,
        config: CepTranslationConfig,
    ) -> Result<TranslatedCepJobGraph> {
        CepJobGraphTranslator::new(config).translate_pattern(self)
    }
}

impl<T> PatternStream<T> {
    /// Compile the stream definition. Buffered events and active paths belong to snapshots.
    pub fn compile_to_job_graph(
        &self,
        config: CepTranslationConfig,
    ) -> Result<TranslatedCepJobGraph> {
        CepJobGraphTranslator::new(config).translate(self)
    }
}

impl CepJobGraphTranslator {
    pub fn new(config: CepTranslationConfig) -> Self {
        Self { config }
    }

    pub fn translate<T>(&self, stream: &PatternStream<T>) -> Result<TranslatedCepJobGraph> {
        let nfa = stream.nfa();
        self.build(&nfa.stages, nfa.window_ms, nfa.states().to_vec())
    }

    pub fn translate_pattern<T>(&self, pattern: &Pattern<T>) -> Result<TranslatedCepJobGraph> {
        if let Some(error) = pattern.error {
            return Err(invalid(error));
        }
        let states = compile_states(pattern.stages.iter().map(|s| &s.spec))?;
        self.build(&pattern.stages, pattern.window_ms(), states)
    }

    fn build<T>(
        &self,
        stages: &[Stage<T>],
        window_ms: Option<u64>,
        nfa_states: Vec<State>,
    ) -> Result<TranslatedCepJobGraph> {
        let config = &self.config;
        let max = config.max_parallelism()?;
        // Stable operator identity across job IDs and rescaling. As in DataStream,
        // derive each vertex ID from its head operator and data set ID from the input port.
        let vertex = |name: &str, id: OperatorID| JobVertex {
            id: JobVertexID::from_bytes(*id.as_bytes()),
            name: name.into(),
            operator_ids: vec![id],
            metadata: Default::default(),
            parallelism: config.parallelism,
            max_parallelism: Some(max),
            inputs: Vec::new(),
            results: Vec::new(),
        };
        let mut source = vertex("Source", OperatorID::from_parts(1, 0));
        let mut cep = vertex(config.operator_name(), OperatorID::from_parts(9, 1));
        let mut sink = vertex("Sink", OperatorID::from_parts(8, 2));
        let mut partitioners = BTreeMap::new();
        let mut connect =
            |from: &mut JobVertex, to: &mut JobVertex, position, partitioner: CepPartitioner| {
                let id = IntermediateDataSetID::from_parts(position, 0);
                from.results.push(IntermediateDataSet {
                    id,
                    producer: from.id,
                    result_type: ResultPartitionType::PipelinedBounded,
                });
                to.inputs.push(JobEdge {
                    output_tag: None,
                    source: id,
                    target: to.id,
                    distribution_pattern: partitioner.distribution_pattern(),
                    is_broadcast: false,
                    is_forward: partitioner == CepPartitioner::Forward,
                    type_number: 0,
                });
                partitioners.insert(id, partitioner);
            };
        connect(&mut source, &mut cep, 1, config.input_partitioner(max));
        connect(&mut cep, &mut sink, 2, CepPartitioner::Forward);

        let operator = CepOperatorMetadata {
            vertex_id: cep.id,
            id: cep.operator_ids[0],
            pattern: CepPatternSpec {
                stages: stages.iter().map(|s| s.spec.clone()).collect(),
                condition_stages: stages
                    .iter()
                    .filter(|s| s.predicate.is_some())
                    .map(|s| s.spec.name.clone())
                    .collect(),
                window_ms,
                after_match_skip_strategy: config.after_match_skip_strategy.clone(),
            },
            nfa_states,
            nfa_state_name: NFA_STATE_NAME.into(),
            event_queue_state_name: config.event_queue_state_name().map(String::from),
            timeout_handling: config.timeout_output_tag.is_some(),
        };
        let plan = TranslatedCepJobGraph {
            job_graph: JobGraph {
                job_id: config.job_id,
                job_name: config.job_name.clone(),
                vertices: vec![source, cep, sink],
            },
            config: config.clone(),
            operator,
            partitioners,
        };
        plan.validate()?;
        Ok(plan)
    }
}

impl TranslatedCepJobGraph {
    /// Validate the native graph and the ID links in a received portable plan.
    pub fn validate(&self) -> Result<()> {
        let config = &self.config;
        config.validate()?;
        let graph = &self.job_graph;
        graph.topologically_sorted_vertices()?;
        let [source, cep, sink] = graph.vertices.as_slice() else {
            return Err(invalid("expected a Source -> CEP -> Sink chain"));
        };
        if graph.job_id != config.job_id
            || graph.job_name != config.job_name
            || source.name != "Source"
            || cep.name != config.operator_name()
            || sink.name != "Sink"
            || !source.inputs.is_empty()
            || !sink.results.is_empty()
            || self.partitioners.len() != 2
        {
            return Err(invalid("inconsistent CEP JobGraph"));
        }
        let max = config.max_parallelism()?;
        for vertex in &graph.vertices {
            let [id] = vertex.operator_ids.as_slice() else {
                return Err(invalid("expected one operator per CEP job vertex"));
            };
            if vertex.parallelism != config.parallelism
                || vertex.max_parallelism != Some(max)
                || vertex.id.as_bytes() != id.as_bytes()
            {
                return Err(invalid("inconsistent CEP vertex identity or parallelism"));
            }
        }
        let op = &self.operator;
        if op.vertex_id != cep.id
            || op.id != cep.operator_ids[0]
            || op.pattern.after_match_skip_strategy != config.after_match_skip_strategy
            || op.nfa_states != op.pattern.compile()?
            || op.nfa_state_name != NFA_STATE_NAME
            || op.event_queue_state_name.as_deref() != config.event_queue_state_name()
            || op.timeout_handling != config.timeout_output_tag.is_some()
        {
            return Err(invalid("inconsistent CEP operator metadata"));
        }
        for (from, to, partitioner) in [
            (source, cep, config.input_partitioner(max)),
            (cep, sink, CepPartitioner::Forward),
        ] {
            let ([result], [edge]) = (from.results.as_slice(), to.inputs.as_slice()) else {
                return Err(invalid("expected one intermediate result per CEP edge"));
            };
            if result.id != edge.source
                || result.result_type != ResultPartitionType::PipelinedBounded
                || edge.type_number != 0
                || edge.is_broadcast
                || edge.is_forward != (partitioner == CepPartitioner::Forward)
                || edge.distribution_pattern != partitioner.distribution_pattern()
                || self.partitioners.get(&result.id) != Some(&partitioner)
            {
                return Err(invalid("invalid CEP edge or key-group assignment"));
            }
        }
        Ok(())
    }

    /// Lossless plan JSON, including the NFA and its deployment metadata.
    pub fn to_json(&self) -> Result<String> {
        self.validate()?;
        serde_json::to_string(self).map_err(serialization)
    }

    pub fn from_json(json: &str) -> Result<Self> {
        let plan: Self = serde_json::from_str(json).map_err(serialization)?;
        plan.validate()?;
        Ok(plan)
    }

    /// Project to the same strict schema as DataStream's to_submission_json.
    /// The v1 numeric runner cannot bind CEP predicates. Keep the full plan for deployment.
    pub fn to_submission_json(&self) -> Result<String> {
        self.validate()?;
        let graph = &self.job_graph;
        let vertices: Vec<_> = graph
            .vertices
            .iter()
            .map(|v| {
                json!({
                    "id": v.id,
                    "name": v.name,
                    "operator_ids": v.operator_ids,
                    "parallelism": v.parallelism,
                    "max_parallelism": v.max_parallelism,
                    "slot_sharing_group": self.config.slot_sharing_group,
                    "values": null,
                })
            })
            .collect();
        let edges: Vec<_> = graph
            .vertices
            .windows(2)
            .map(|pair| {
                let edge = &pair[1].inputs[0];
                json!({
                    "source": pair[0].id,
                    "target": edge.target,
                    "data_set_id": edge.source,
                    "type_number": edge.type_number,
                    "is_forward": edge.is_forward,
                    "is_broadcast": edge.is_broadcast,
                    "distribution_pattern": match edge.distribution_pattern {
                        DistributionPattern::Pointwise => "POINTWISE",
                        DistributionPattern::AllToAll => "ALL_TO_ALL",
                    },
                    "result_type": "PIPELINED_BOUNDED",
                })
            })
            .collect();
        let checkpoint = self.config.checkpoint.as_ref().map(|cp| {
            json!({
                "enabled": true, "interval_ms": cp.interval_ms, "timeout_ms": cp.timeout_ms,
            })
        });
        serde_json::to_string(&json!({
            "schema_version": 1,
            "job_id": graph.job_id,
            "job_name": graph.job_name,
            "parallelism": self.config.parallelism,
            "vertices": vertices,
            "edges": edges,
            "checkpoint": checkpoint,
            "restore_savepoint_path": self.config.restore_savepoint_path,
            "allow_non_restored_state": self.config.allow_non_restored_state,
        }))
        .map_err(serialization)
    }
}
