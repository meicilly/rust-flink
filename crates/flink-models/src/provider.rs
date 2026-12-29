//! Object-safe inference contracts and provider discovery by name.

use crate::{
    invalid, AsyncInferenceRunner, CatalogModel, InferenceConfig, Result, RowData,
    SyncInferenceRunner,
};
use async_trait::async_trait;
use std::{collections::BTreeMap, sync::Arc};

/// Synchronous one-to-one inference. Implementations may override the batch
/// method for native batching and must preserve the input order and row count.
pub trait PredictFunction: Send + Sync {
    /// Compute a single prediction.
    fn predict(&self, input: &RowData) -> Result<RowData>;

    /// Predict in order. The default stops at the first failing row.
    fn predict_batch(&self, inputs: &[RowData]) -> Result<Vec<RowData>> {
        inputs.iter().map(|row| self.predict(row)).collect()
    }
}

/// Non-blocking inference suitable for a Tokio task. Implementations should
/// yield while waiting for I/O and tolerate their future being dropped on timeout.
#[async_trait]
pub trait AsyncPredictFunction: Send + Sync {
    /// Compute a single prediction without blocking the executor.
    async fn predict_async(&self, input: &RowData) -> Result<RowData>;

    /// Return one result per input in order. Override to issue one batch RPC.
    async fn predict_batch_async(&self, inputs: &[RowData]) -> Result<Vec<RowData>> {
        let mut outputs = Vec::with_capacity(inputs.len());
        for input in inputs {
            outputs.push(self.predict_async(input).await?);
        }
        Ok(outputs)
    }
}

/// Factory for the two execution modes of a catalog model.
pub trait ModelProvider: Send + Sync {
    /// Stable, case-sensitive name used by the model descriptor.
    fn name(&self) -> &str;

    /// Resolve the model's options into a synchronous prediction function.
    fn create_predict_function(&self, model: &CatalogModel) -> Result<Arc<dyn PredictFunction>>;

    /// Resolve the model's options into an asynchronous prediction function.
    fn create_async_predict_function(
        &self,
        model: &CatalogModel,
    ) -> Result<Arc<dyn AsyncPredictFunction>>;
}

/// Local registry of provider factories. Function instances can outlive it.
#[derive(Default)]
pub struct ModelProviderRegistry {
    providers: BTreeMap<String, Arc<dyn ModelProvider>>,
}

impl ModelProviderRegistry {
    /// Create an empty registry without implicit providers.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a provider under its own name. Blank and duplicate names fail.
    pub fn register(&mut self, provider: Arc<dyn ModelProvider>) -> Result<()> {
        let name = provider.name();
        if name.trim().is_empty() || self.providers.contains_key(name) {
            return Err(invalid(format!(
                "empty or duplicate model provider '{name}'"
            )));
        }
        self.providers.insert(name.to_owned(), provider);
        Ok(())
    }

    /// Resolve a name or report the unknown provider before opening a function.
    pub fn lookup(&self, name: &str) -> Result<&dyn ModelProvider> {
        self.providers
            .get(name)
            .map(Arc::as_ref)
            .ok_or_else(|| invalid(format!("unknown model provider '{name}'")))
    }

    /// Route a model to its synchronous provider, without execution policies.
    pub fn create_predict_function(
        &self,
        model: &CatalogModel,
    ) -> Result<Arc<dyn PredictFunction>> {
        self.lookup(model.provider())?
            .create_predict_function(model)
    }

    /// Route a model to its asynchronous provider, without execution policies.
    pub fn create_async_predict_function(
        &self,
        model: &CatalogModel,
    ) -> Result<Arc<dyn AsyncPredictFunction>> {
        self.lookup(model.provider())?
            .create_async_predict_function(model)
    }

    /// Open a synchronous function with its catalog schema and execution policies.
    pub fn sync_runner(
        &self,
        model: &CatalogModel,
        config: InferenceConfig,
    ) -> Result<SyncInferenceRunner> {
        SyncInferenceRunner::new(
            model.schema().clone(),
            self.create_predict_function(model)?,
            config,
        )
    }

    /// Open an asynchronous function with its catalog schema and execution policies.
    pub fn async_runner(
        &self,
        model: &CatalogModel,
        config: InferenceConfig,
    ) -> Result<AsyncInferenceRunner> {
        AsyncInferenceRunner::new(
            model.schema().clone(),
            self.create_async_predict_function(model)?,
            config,
        )
    }
}
