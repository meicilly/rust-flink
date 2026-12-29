//! DataStream transformations to a distributed JobGraph.
//!
//! The native graph describes scheduling. The serializable [TranslatedJobGraph]
//! also retains operator declarations and partitioners by their runtime IDs.
//! [TranslatedJobGraph::to_submission_json] projects the graph onto the strict
//! version 1 file format accepted by `flink run --job-graph`. That format
//! supports bounded numeric sources and numeric reductions only. Function and
//! selector names identify code to bind at deployment, never executable Rust.
//!
//! ```
//! use flink_datastream::{ExecutionEnvironment, JobGraphTranslationConfig};
//! let env = ExecutionEnvironment::new();
//! env.set_parallelism(2)?;
//! env.from_collection([1_u64, 2, 3]).map(|n| n + 1).to_sink(drop);
//! let plan = env.compile_to_job_graph(JobGraphTranslationConfig::new("example"))?;
//! assert_eq!(plan.job_graph.vertices.len(), 3);
//! let submission = plan.to_submission_json()?;
//! assert_eq!(env.execute()?.records_written, 3);
//! # Ok::<(), flink_datastream::RhError>(())
//! ```

pub mod job_graph_translator;

pub(crate) use job_graph_translator::{Declarations, Transformation};
pub use job_graph_translator::{JobGraphTranslator, TranslatedJobGraph};

use crate::{RedistributionMode, RedistributionStrategy, Result, WatermarkSpec};
use flink_core::{JobID, OperatorID, StateKind};
use flink_streaming_runtime::WatermarkAlignmentParams;
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CheckpointingMode {
    ExactlyOnce,
    AtLeastOnce,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointConfig {
    pub interval_ms: u64,
    pub timeout_ms: Option<u64>,
    pub mode: CheckpointingMode,
    pub storage: Option<String>,
}

impl CheckpointConfig {
    pub fn new(interval_ms: u64) -> Self {
        Self {
            interval_ms,
            timeout_ms: None,
            mode: CheckpointingMode::ExactlyOnce,
            storage: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StateBackend {
    HashMap,
    EmbeddedRocksDb,
    ForSt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RestartStrategy {
    NoRestart,
    FixedDelay { attempts: u32, delay_ms: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobGraphTranslationConfig {
    pub job_id: JobID,
    pub job_name: String,
    /// An unset default uses the environment's parallelism at translation time.
    pub default_parallelism: Option<u32>,
    pub max_parallelism: Option<u32>,
    pub slot_sharing_group: String,
    /// Fuse compatible, consecutive, single-input operators between source and sink.
    pub operator_chaining: bool,
    /// None disables periodic checkpoints.
    pub checkpoint: Option<CheckpointConfig>,
    pub state_backend: StateBackend,
    pub restart_strategy: RestartStrategy,
    pub restore_savepoint_path: Option<String>,
    pub allow_non_restored_state: bool,
}

impl JobGraphTranslationConfig {
    pub fn new(job_name: impl Into<String>) -> Self {
        Self {
            job_id: JobID::new(),
            job_name: job_name.into(),
            default_parallelism: None,
            max_parallelism: None,
            slot_sharing_group: "default".into(),
            operator_chaining: false,
            checkpoint: None,
            state_backend: StateBackend::HashMap,
            restart_strategy: RestartStrategy::NoRestart,
            restore_savepoint_path: None,
            allow_non_restored_state: false,
        }
    }
}

impl Default for JobGraphTranslationConfig {
    fn default() -> Self {
        Self::new("Flink Streaming Job")
    }
}

impl From<&str> for JobGraphTranslationConfig {
    fn from(name: &str) -> Self {
        Self::new(name)
    }
}

impl From<String> for JobGraphTranslationConfig {
    fn from(name: String) -> Self {
        Self::new(name)
    }
}

/// Source coordination across subtasks, distinct from an aligned generalized
/// watermark, which is a barrier with equal values on all input channels.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatermarkAlignment {
    pub watermark_group: String,
    pub max_allowed_watermark_drift_ms: u64,
    pub update_interval_ms: u64,
}

impl WatermarkAlignment {
    pub fn params(&self) -> Result<WatermarkAlignmentParams> {
        WatermarkAlignmentParams::new(
            &self.watermark_group,
            Duration::from_millis(self.max_allowed_watermark_drift_ms),
            Duration::from_millis(self.update_interval_ms),
        )
    }
}

/// Event-time strategy for a distributed source. Zero delay means monotonous timestamps.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatermarkStrategy {
    pub out_of_orderness_ms: u64,
    pub idle_timeout_ms: Option<u64>,
    pub alignment: Option<WatermarkAlignment>,
}

impl WatermarkStrategy {
    /// A record at max_timestamp - delay may still arrive.
    pub fn watermark_for_max_timestamp(&self, max_timestamp: i64) -> i64 {
        max_timestamp
            .saturating_sub_unsigned(self.out_of_orderness_ms)
            .saturating_sub(1)
    }
}

/// Optional overrides on one transformation, including a sink. Set an explicit
/// ID for stateful operators that must survive changes to traversal order.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorConfig {
    pub name: Option<String>,
    pub id: Option<OperatorID>,
    pub parallelism: Option<u32>,
    pub max_parallelism: Option<u32>,
    pub slot_sharing_group: Option<String>,
    pub watermark_strategy: Option<WatermarkStrategy>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OperatorKind {
    Source,
    Map,
    FlatMap,
    Filter,
    Process,
    Reduce,
    TwoInputProcess,
    Sink,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeySelectorMetadata {
    pub name: String,
    pub key_type: String,
}

/// Each physical edge gets a distinct intermediate data set. KeyBy uses the
/// consumer's key groups and Flink's Java hashCode/MurmurHash assignment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamPartitioner {
    Forward,
    Rebalance,
    KeyBy {
        selector: KeySelectorMetadata,
        parallelism: u32,
        max_parallelism: u32,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "StateKind")]
enum StateKindDef {
    Value,
    List,
    Map,
    Reducing,
    Aggregating,
}

/// Portable part of a V2 state declaration. Rust TypeId is process-local.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateMetadata {
    pub name: String,
    #[serde(with = "StateKindDef")]
    pub kind: StateKind,
    pub redistribution_mode: RedistributionMode,
    pub redistribution_strategy: Option<RedistributionStrategy>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperatorMetadata {
    pub id: OperatorID,
    pub name: String,
    pub kind: OperatorKind,
    pub implementation: String,
    pub states: Vec<StateMetadata>,
    pub watermarks: Vec<WatermarkSpec>,
    pub watermark_strategy: Option<WatermarkStrategy>,
    /// Only losslessly representable bounded integer inputs can be sent as v1 values.
    pub source_values: Option<Vec<u64>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VertexMetadata {
    pub slot_sharing_group: String,
    /// Head first, in the same order as JobVertex.operator_ids.
    pub operators: Vec<OperatorMetadata>,
}
