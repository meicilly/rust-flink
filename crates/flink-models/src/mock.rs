//! Deterministic local predictions with per-invocation delay and fault injection.

use crate::{
    invalid, AsyncPredictFunction, CatalogModel, ErrorCode, FieldValue, ModelProvider,
    PredictFunction, Result, RhError, RowData,
};
use async_trait::async_trait;
use parking_lot::Mutex;
use std::{sync::Arc, time::Duration};

/// Observations made at entry to the mock, including failed and timed-out attempts.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MockStats {
    /// Number of single-row function calls.
    pub single_calls: usize,
    /// Sizes of native batches, in the order in which the calls started.
    pub batch_sizes: Vec<usize>,
}

impl MockStats {
    /// Total number of invocations, counting a batch as one invocation.
    pub fn calls(&self) -> usize {
        self.single_calls + self.batch_sizes.len()
    }
}

type Rule = dyn Fn(&RowData) -> Result<RowData> + Send + Sync;

/// A shared sync/async test function. Each invocation takes one delay and one
/// fault decision, even for a native batch. No lock is held while executing a rule.
pub struct MockPredictFunction {
    rule: Box<Rule>,
    delay: Duration,
    failures: usize,
    error_code: ErrorCode,
    stats: Mutex<MockStats>,
}

impl MockPredictFunction {
    /// Echo all fields and the original changelog kind.
    pub fn echo() -> Self {
        Self::custom(|row| Ok(row.clone()))
    }

    /// Return one Double equal to the bias plus the weighted sum of the inputs.
    /// Requires exactly one non-null numeric field per weight.
    pub fn linear(weights: Vec<f64>, bias: f64) -> Self {
        Self::custom(move |row| {
            let score = score(row, &weights, bias)?;
            Ok(RowData::with_kind(
                row.kind,
                vec![FieldValue::Double(score)],
            ))
        })
    }

    /// Return one Boolean indicating whether the linear score reaches the threshold.
    pub fn classify(weights: Vec<f64>, bias: f64, threshold: f64) -> Self {
        Self::custom(move |row| {
            let class = score(row, &weights, bias)? >= threshold;
            Ok(RowData::with_kind(
                row.kind,
                vec![FieldValue::Boolean(class)],
            ))
        })
    }

    /// Supply a local row transformation. It should run quickly, as it also
    /// executes directly in the calling task in asynchronous mode.
    pub fn custom(rule: impl Fn(&RowData) -> Result<RowData> + Send + Sync + 'static) -> Self {
        Self {
            rule: Box::new(rule),
            delay: Duration::ZERO,
            failures: 0,
            error_code: ErrorCode::Network,
            stats: Mutex::default(),
        }
    }

    /// Delay every attempt. The asynchronous path uses the Tokio clock.
    pub fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }

    /// Fail the first `count` invocations across both modes with the given code.
    /// For example, the default retry policy treats Network as transient and
    /// Config as permanent.
    pub fn with_failures(mut self, count: usize, code: ErrorCode) -> Self {
        self.failures = count;
        self.error_code = code;
        self
    }

    /// Snapshot invocation counts and batch sizes.
    pub fn stats(&self) -> MockStats {
        self.stats.lock().clone()
    }

    fn record(&self, batch_size: Option<usize>) -> Result<()> {
        let mut stats = self.stats.lock();
        match batch_size {
            Some(size) => stats.batch_sizes.push(size),
            None => stats.single_calls += 1,
        }
        let attempt = stats.calls();
        if attempt <= self.failures {
            return Err(RhError::new(
                self.error_code,
                format!("injected failure on call {attempt}"),
            ));
        }
        Ok(())
    }

    fn start(&self, batch_size: Option<usize>) -> Result<()> {
        let outcome = self.record(batch_size);
        if !self.delay.is_zero() {
            std::thread::sleep(self.delay);
        }
        outcome
    }

    async fn start_async(&self, batch_size: Option<usize>) -> Result<()> {
        let outcome = self.record(batch_size);
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        outcome
    }
}

fn score(input: &RowData, weights: &[f64], bias: f64) -> Result<f64> {
    if input.arity() != weights.len() {
        return Err(invalid(format!(
            "expected {} numeric features, got {}",
            weights.len(),
            input.arity()
        )));
    }
    let mut sum = bias;
    for (index, (field, weight)) in input.fields.iter().zip(weights).enumerate() {
        let value = field
            .as_f64()
            .ok_or_else(|| invalid(format!("feature {index} is not numeric")))?;
        sum += value * weight;
    }
    Ok(sum)
}

impl PredictFunction for MockPredictFunction {
    fn predict(&self, input: &RowData) -> Result<RowData> {
        self.start(None)?;
        (self.rule)(input)
    }

    fn predict_batch(&self, inputs: &[RowData]) -> Result<Vec<RowData>> {
        self.start(Some(inputs.len()))?;
        inputs.iter().map(&self.rule).collect()
    }
}

#[async_trait]
impl AsyncPredictFunction for MockPredictFunction {
    async fn predict_async(&self, input: &RowData) -> Result<RowData> {
        self.start_async(None).await?;
        (self.rule)(input)
    }

    async fn predict_batch_async(&self, inputs: &[RowData]) -> Result<Vec<RowData>> {
        self.start_async(Some(inputs.len())).await?;
        inputs.iter().map(&self.rule).collect()
    }
}

/// A named provider sharing one preconfigured mock across functions and runners.
/// Register different names to route models to different local rules.
pub struct MockModelProvider {
    name: String,
    function: Arc<MockPredictFunction>,
}

impl MockModelProvider {
    /// Bind a rule or an existing shared mock to the supplied provider name.
    pub fn new(name: impl Into<String>, function: impl Into<Arc<MockPredictFunction>>) -> Self {
        Self {
            name: name.into(),
            function: function.into(),
        }
    }

    /// Snapshot calls made through any function returned by this provider.
    pub fn stats(&self) -> MockStats {
        self.function.stats()
    }
}

impl ModelProvider for MockModelProvider {
    fn name(&self) -> &str {
        &self.name
    }

    fn create_predict_function(&self, _model: &CatalogModel) -> Result<Arc<dyn PredictFunction>> {
        Ok(self.function.clone())
    }

    fn create_async_predict_function(
        &self,
        _model: &CatalogModel,
    ) -> Result<Arc<dyn AsyncPredictFunction>> {
        Ok(self.function.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FieldValue as V, RowKind};

    #[test]
    fn linear_scoring_and_threshold_classification_keep_changelog_kind() -> Result<()> {
        let input = RowData::with_kind(RowKind::UpdateBefore, vec![V::SmallInt(3), V::Float(0.5)]);
        let linear = MockPredictFunction::linear(vec![2.0, -1.0], 1.0);
        let classifier = MockPredictFunction::classify(vec![2.0, -1.0], 1.0, 6.5);
        let score = linear.predict(&input)?;
        assert_eq!(score, RowData::with_kind(input.kind, vec![V::Double(6.5)]));
        let below = RowData::insert(vec![V::Int(2), V::Double(0.5)]);
        assert_eq!(
            classifier.predict_batch(&[input, below])?,
            [
                RowData::with_kind(RowKind::UpdateBefore, vec![V::Boolean(true)]),
                RowData::insert(vec![V::Boolean(false)]),
            ]
        );
        assert_eq!(classifier.stats().batch_sizes, [2]);
        Ok(())
    }

    #[test]
    fn scoring_rejects_incorrect_dimensions_and_non_numeric_features() {
        let linear = MockPredictFunction::linear(vec![1.0], 0.0);
        for fields in [
            vec![],
            vec![V::Int(1), V::Int(2)],
            vec![V::Null],
            vec![V::Timestamp(1)],
            vec![V::VarChar("2".into())],
        ] {
            assert_eq!(
                linear.predict(&RowData::insert(fields)).unwrap_err().code(),
                ErrorCode::Config
            );
        }
    }

    #[tokio::test]
    async fn fault_budget_counts_invocations_across_both_modes() -> Result<()> {
        let mock = MockPredictFunction::echo().with_failures(2, ErrorCode::Rpc);
        let row = RowData::insert(vec![V::Int(1)]);
        let batch = vec![row.clone(); 5];
        assert_eq!(
            mock.predict_batch(&batch).unwrap_err().code(),
            ErrorCode::Rpc
        );
        assert_eq!(
            mock.predict_async(&row).await.unwrap_err().code(),
            ErrorCode::Rpc
        );
        assert_eq!(mock.predict_batch_async(&batch).await?, batch);
        assert_eq!(mock.predict(&row)?, row);
        assert_eq!(
            mock.stats(),
            MockStats {
                single_calls: 2,
                batch_sizes: vec![5, 5]
            }
        );
        Ok(())
    }
}
