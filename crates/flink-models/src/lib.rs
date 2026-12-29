//! Row-oriented model inference for Flink tables (FLIP-437).
//!
//! A [ModelDescriptor] describes a model independently of its catalog name.
//! A [ModelProviderRegistry] resolves that model to a synchronous or asynchronous
//! function. Wrap the function in a [SyncInferenceRunner] or [AsyncInferenceRunner]
//! to apply the model's schema and execution policies.
//!
//! ```
//! use flink_models::*;
//! use std::sync::Arc;
//!
//! let descriptor = ModelDescriptor::builder()
//!     .provider("local")
//!     .input_schema(Schema::new(vec![Column::new("x", LogicalType::Int).not_null()]))
//!     .output_schema(Schema::new(vec![Column::new("score", LogicalType::Double)]))
//!     .build()?;
//! let model = CatalogModel::new(ObjectIdentifier::new("main", "ml", "score"), descriptor)?;
//! let mut providers = ModelProviderRegistry::new();
//! providers.register(Arc::new(MockModelProvider::new(
//!     "local", MockPredictFunction::linear(vec![2.0], 1.0),
//! )))?;
//! let runner = providers.sync_runner(&model, InferenceConfig::default())?;
//! let output = runner.predict(&RowData::insert(vec![FieldValue::Int(3)]))?;
//! assert_eq!(output.fields, [FieldValue::Double(7.0)]);
//! # Ok::<(), RhError>(())
//! ```

#![deny(missing_docs)]

mod cache;
mod catalog;
mod config;
mod inference;
mod mock;
mod provider;
mod schema;

pub use cache::CacheStats;
pub use catalog::{CatalogModel, ModelCatalog, ModelDescriptor, ModelDescriptorBuilder};
pub use config::{CacheConfig, CachePolicy, InferenceConfig, RetryPolicy};
pub use flink_table_common::{
    Column, FieldValue, LogicalType, ObjectIdentifier, RowData, RowKind, Schema,
};
pub use inference::{AsyncInferenceRunner, InferenceMetrics, SyncInferenceRunner};
pub use mock::{MockModelProvider, MockPredictFunction, MockStats};
pub use provider::{AsyncPredictFunction, ModelProvider, ModelProviderRegistry, PredictFunction};
pub use rh_common_error::{ErrorCode, Result, RhError};
pub use schema::ModelSchema;

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}
