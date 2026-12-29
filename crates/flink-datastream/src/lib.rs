//! Flink 2.0 DataStream API V2 for bounded local execution and JobGraph translation.
//!
//! Operators are lazy. [DataStream::collect] runs a pipeline immediately, while
//! [DataStream::to_sink] registers it for [ExecutionEnvironment::execute]. The
//! local runner visits records serially in either execution mode.
//! [ExecutionEnvironment::compile_to_job_graph] translates pending sinks
//! without draining them. [DataStream::compile_to_job_graph] translates just
//! the upstream operators of a stream. See [translator] for the wire formats.
//!
//! ```
//! use flink_datastream::*;
//! let env = ExecutionEnvironment::new();
//! let running = env.from_collection([1, 2, 3, 4])
//!     .key_by(|n| n % 2)
//!     .reduce(|a, b| a + b)
//!     .collect()?;
//! assert_eq!(running, [1, 2, 4, 6]);
//! # Ok::<(), RhError>(())
//! ```

mod context;
mod process;
mod state;
mod stream;
pub mod translator;
mod watermark;

pub use context::{
    EventTimeManager, NonPartitionedContext, PartitionedContext, ProcessingTimeManager,
};
pub use process::{
    Collector, OneInputStreamProcessFunction, TwoInputNonBroadcastStreamProcessFunction,
};
pub use rh_common_error::{Result, RhError};
pub use state::{
    ListState, ListStateDeclaration, MapState, MapStateDeclaration, RedistributionMode,
    RedistributionStrategy, StateDeclaration, StateManager, ValueState, ValueStateDeclaration,
};
pub use stream::{
    DataStream, ExecutionEnvironment, JobExecutionResult, KeyedStream, RuntimeExecutionMode,
    StreamEvent,
};
pub use translator::{
    CheckpointConfig, CheckpointingMode, JobGraphTranslationConfig, JobGraphTranslator,
    KeySelectorMetadata, OperatorConfig, OperatorKind, OperatorMetadata, RestartStrategy,
    StateBackend, StateMetadata, StreamPartitioner, TranslatedJobGraph, VertexMetadata,
    WatermarkAlignment, WatermarkStrategy,
};
pub use watermark::{
    HandlingStrategy, Watermark, WatermarkCombiner, WatermarkDeclaration, WatermarkEvent,
    WatermarkHandlingResult, WatermarkSpec, EVENT_TIME,
};

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(rh_common_error::ErrorCode::Config, message)
}

#[cfg(test)]
mod tests;
