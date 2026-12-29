use crate::{MetricReporter, MetricValue, MetricsSnapshot, ReporterConfig};
use rh_common_error::Result;

/// Emits one structured INFO event per series. Tracing callsites have a static
/// target, so the configured runtime destination is carried in the target field.
#[derive(Default)]
pub struct TracingReporter {
    config: ReporterConfig,
}

impl TracingReporter {
    pub fn new() -> Self {
        Self::default()
    }
}

impl MetricReporter for TracingReporter {
    fn name(&self) -> &str {
        "tracing"
    }

    fn open(&mut self, config: &ReporterConfig) -> Result<()> {
        self.config = config.clone();
        Ok(())
    }

    fn report(&self, snapshot: &MetricsSnapshot) -> Result<()> {
        for sample in snapshot.samples() {
            let target = &self.config.target;
            let metric = format!("{}{}", self.config.prefix, sample.name);
            let labels = &sample.labels;
            match &sample.value {
                MetricValue::Counter(value) => tracing::info!(
                    target: "flink_metrics", %target, %metric, ?labels, kind = "counter", value
                ),
                MetricValue::Gauge(value) => tracing::info!(
                    target: "flink_metrics", %target, %metric, ?labels, kind = "gauge", value
                ),
                MetricValue::Histogram { count, quantiles } => tracing::info!(
                    target: "flink_metrics", %target, %metric, ?labels, kind = "histogram", count, ?quantiles
                ),
            }
        }
        Ok(())
    }
}
