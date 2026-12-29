use crate::{MetricsRegistry, MetricsSnapshot};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReporterConfig {
    pub prefix: String,
    pub target: String,
}

impl Default for ReporterConfig {
    fn default() -> Self {
        Self {
            prefix: String::new(),
            target: "flink_metrics".to_owned(),
        }
    }
}

/// The registry opens each reporter once before reporting and closes it
/// on removal. Stateless reporters need only implement name and report.
pub trait MetricReporter: Send + Sync {
    fn name(&self) -> &str;

    fn open(&mut self, _config: &ReporterConfig) -> Result<()> {
        Ok(())
    }

    fn report(&self, snapshot: &MetricsSnapshot) -> Result<()>;

    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

/// Every reporter is attempted, including those ordered after a failure.
pub type ReporterResults = BTreeMap<String, Result<()>>;

#[derive(Default)]
pub struct ReporterRegistry {
    reporters: BTreeMap<String, Box<dyn MetricReporter>>,
}

impl ReporterRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &mut self,
        mut reporter: Box<dyn MetricReporter>,
        config: &ReporterConfig,
    ) -> Result<()> {
        let name = reporter.name().to_owned();
        if name.is_empty() || self.reporters.contains_key(&name) {
            return Err(RhError::new(
                ErrorCode::Config,
                format!("empty or duplicate reporter name {name:?}"),
            ));
        }
        reporter.open(config)?;
        self.reporters.insert(name, reporter);
        Ok(())
    }

    pub fn unregister(&mut self, name: &str) -> Result<bool> {
        let Some(mut reporter) = self.reporters.remove(name) else {
            return Ok(false);
        };
        reporter.close()?;
        Ok(true)
    }

    pub fn report_all(&self, metrics: &MetricsRegistry) -> ReporterResults {
        if self.reporters.is_empty() {
            return ReporterResults::new();
        }
        let snapshot = metrics.snapshot();
        self.reporters
            .iter()
            .map(|(name, reporter)| (name.clone(), reporter.report(&snapshot)))
            .collect()
    }

    pub fn close_all(&mut self) -> ReporterResults {
        std::mem::take(&mut self.reporters)
            .into_iter()
            .map(|(name, mut reporter)| (name, reporter.close()))
            .collect()
    }
}

impl Drop for ReporterRegistry {
    fn drop(&mut self) {
        self.close_all();
    }
}
