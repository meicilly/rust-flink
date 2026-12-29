//! Complex event processing with overlapping local matches and distributed job plans.
//!
//! Use [`CepOperator`] for ordered input, [`KeyedCepOperator`] for independent
//! keys, or [`PatternStream`] to order events by timestamp at watermarks.
//! [`CepJobGraphTranslator`] compiles a pattern or stream into a distributed job graph.
//!
//! ```
//! use flink_libraries::cep::{CepOperator, Pattern};
//! use std::time::Duration;
//!
//! let pattern = Pattern::<i32>::begin("low").where_cond(|&n| n < 5)
//!     .followed_by("high").where_cond(|&n| n > 10)
//!     .within(Duration::from_millis(10));
//! let mut op = CepOperator::new(pattern)?;
//! op.process_element(3, 100);
//! let result = op.process_element(12, 110);
//! assert_eq!(result.matches[0].events["low"], [3]);
//! # Ok::<(), rh_common_error::RhError>(())
//! ```
pub mod cep_job_graph_translator;
mod nfa;
mod operator;
mod pattern;

pub use cep_job_graph_translator::{
    AfterMatchSkipStrategy, CepCheckpointingMode, CepDistributedCheckpointConfig, CepDistribution,
    CepJobGraphTranslator, CepKeySelector, CepOperatorMetadata, CepPartitioner, CepPatternSpec,
    CepTranslationConfig, CepWatermarkConfig, TranslatedCepJobGraph,
};
pub use nfa::{Nfa, State, StateTransition};
pub use operator::{
    CepOperator, CepSnapshot, KeyedCepOperator, KeyedCepSnapshot, PatternStream,
    PatternStreamSnapshot,
};
pub use pattern::{CepContiguity, CepPatternStage, CepQuantifier, Pattern};

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Skipped optional nodes are absent. Each list is in consumption order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PatternMatch<T> {
    pub events: BTreeMap<String, Vec<T>>,
    pub start_timestamp_ms: i64,
    pub end_timestamp_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimedOutPartialMatch<T> {
    pub partial_match: PatternMatch<T>,
    /// The inclusive deadline, independent of how far the watermark jumped.
    pub timeout_timestamp_ms: i64,
}

/// Complete matches and the timeout side output produced by one call.
#[derive(Debug, PartialEq, Eq)]
pub struct CepOutput<T> {
    pub matches: Vec<PatternMatch<T>>,
    pub timed_out: Vec<TimedOutPartialMatch<T>>,
}

impl<T> Default for CepOutput<T> {
    fn default() -> Self {
        Self {
            matches: Vec::new(),
            timed_out: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests;
